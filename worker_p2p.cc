#include "worker_p2p.hh"

#include "distributed_scheduler.hh"

#include <iostream>
#include <sys/socket.h>

namespace {
/// Read exactly one length-prefixed frame, looping until the decoder yields a
/// complete message. A single read() can return a partial frame (the length
/// prefix split from its payload across TCP segments); reading once and bailing
/// would drop an in-flight steal whose claim has already been handed off.
[[nodiscard]] std::optional<std::string> read_one_frame( TCPSocket& sock )
{
   LengthPrefixDecoder inbound;
   while ( true ) {
      std::string chunk;
      if ( auto r = sock.read( chunk ); !r || chunk.empty() ) return std::nullopt;
      inbound.append( chunk );
      auto popped = inbound.pop_ready_message();
      if ( !popped ) return std::nullopt;
      if ( *popped ) return std::move( **popped );
   }
}
} // namespace

WorkerP2P::~WorkerP2P() { stop_listener(); }

Result<> WorkerP2P::start_listener( std::string host, std::string port, DistributedScheduler* scheduler )
{
   scheduler_.store( scheduler );
   auto listener_r = tcp_listen( Address( host, port ) );
   if ( !listener_r ) return Err( std::move( listener_r ).error() );
   listener_ = std::move( *listener_r );
   listener_->set_reuseaddr();
   running_ = true;
   server_thread_ = std::thread( [this] { serve_loop(); } );
   return {};
}

std::string WorkerP2P::local_port() const
{
   if ( !listener_ ) return {};
   return std::to_string( listener_->local_address().port() );
}

void WorkerP2P::stop_listener()
{
   running_ = false;
   if ( listener_ ) listener_->shutdown( SHUT_RDWR );
   listener_.reset();
   if ( server_thread_.joinable() ) server_thread_.join();
}

void WorkerP2P::serve_loop()
{
   while ( running_ && listener_ ) {
      auto accepted = listener_->accept();
      if ( !accepted ) continue;
      TCPSocket conn = *std::move( accepted );
      auto req = read_one_frame( conn );
      if ( !req ) continue;
      if ( *req != "STEAL_REQ" ) continue;
      DistributedScheduler* scheduler = scheduler_.load();
      auto stolen = scheduler ? scheduler->pop_stealable_tail() : std::nullopt;
      if ( !stolen ) {
         (void)write_length_prefixed( conn, std::string_view { "STEAL_EMPTY" } );
         continue;
      }
      // Shed the surplus back to the shared pending queue (loss-free) and drop
      // our claim; the reply below is only a hint telling the thief which task to
      // claim. If shedding fails, keep the task and report nothing to steal.
      if ( stolen->type == TaskType::Aggregate ) {
         if ( auto r = scheduler->shed_to_pending( *stolen ); !r ) {
            // Shedding failed (shared-state error): we already popped the task, so
            // hand it back to our own deque to keep ownership and report nothing.
            scheduler->push_local( *stolen );
            (void)write_length_prefixed( conn, std::string_view { "STEAL_EMPTY" } );
            continue;
         }
      }
      std::string payload = "STEAL_OK\t";
      if ( stolen->type == TaskType::Aggregate ) {
         payload += encode_aggregate( stolen->partition_id, stolen->num_subpartitions, stolen->url );
      } else {
         payload += encode_merge( stolen->subpartition );
      }
      (void)write_length_prefixed( conn, std::string_view { payload } );
   }
}

std::optional<Task> WorkerP2P::try_steal( const PeerEndpoint& peer )
{
   try {
      const Address addr( peer.host, peer.port );
      auto sock_r = tcp_connect_with_retries( addr, 1 );
      if ( !sock_r ) return std::nullopt;
      TCPSocket sock = std::move( *sock_r );
      if ( auto r = write_length_prefixed( sock, std::string_view { "STEAL_REQ" } ); !r ) return std::nullopt;
      auto frame = read_one_frame( sock );
      if ( !frame ) return std::nullopt;
      const std::string& msg = *frame;
      constexpr std::string_view ok_prefix = "STEAL_OK\t";
      if ( msg == "STEAL_EMPTY" ) return std::nullopt;
      if ( !msg.starts_with( ok_prefix ) ) return std::nullopt;
      const std::string_view task_line = std::string_view { msg }.substr( ok_prefix.size() );
      auto task = decode_task( task_line );
      if ( !task ) return std::nullopt;
      return *task;
   } catch ( const std::exception& ) {
      return std::nullopt;
   }
}
