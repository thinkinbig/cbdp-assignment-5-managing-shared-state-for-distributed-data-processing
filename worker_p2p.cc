#include "worker_p2p.hh"

#include "distributed_scheduler.hh"
#include "protocol/framed_session.hh"
#include "protocol/p2p_messages.hh"

#include <iostream>
#include <sys/socket.h>

namespace {
[[nodiscard]] std::optional<std::string> read_one_frame( TCPSocket& sock )
{
   FramedSession session;
   auto frame = session.read_next_frame( sock );
   if ( !frame || !*frame ) return std::nullopt;
   return std::move( **frame );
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
      if ( *req != steal_request_payload ) continue;
      DistributedScheduler* scheduler = scheduler_.load();
      auto stolen = scheduler ? scheduler->pop_stealable_tail() : std::nullopt;
      if ( !stolen ) {
         (void)write_length_prefixed( conn, steal_empty_payload );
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
            (void)write_length_prefixed( conn, steal_empty_payload );
            continue;
         }
      }
      (void)write_length_prefixed( conn, encode_steal_ok( *stolen ) );
   }
}

std::optional<Task> WorkerP2P::try_steal( const PeerEndpoint& peer )
{
   try {
      const Address addr( peer.host, peer.port );
      auto sock_r = tcp_connect_with_retries( addr, 1 );
      if ( !sock_r ) return std::nullopt;
      TCPSocket sock = std::move( *sock_r );
      if ( auto r = write_length_prefixed( sock, steal_request_payload ); !r ) return std::nullopt;
      auto frame = read_one_frame( sock );
      if ( !frame ) return std::nullopt;
      return parse_steal_response( *frame );
   } catch ( const std::exception& ) {
      return std::nullopt;
   }
}
