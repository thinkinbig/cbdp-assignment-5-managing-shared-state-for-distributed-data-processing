#include "distributed_scheduler.hh"

#include "scheduler_keys.hh"
#include "worker_p2p.hh"

#include <algorithm>
#include <cstdlib>
#include <thread>

namespace {

[[nodiscard]] size_t claim_batch_size()
{
   if ( const char* s = std::getenv( "CBDP_CLAIM_BATCH" ); s && *s ) {
      if ( const long v = std::strtol( s, nullptr, 10 ); v > 0 ) return static_cast<size_t>( v );
   }
   return 8;
}

/// Parse the worker-id (first tab-delimited field) out of a claim record.
[[nodiscard]] std::optional<int> claim_owner( const std::string& record )
{
   const auto tab = record.find( '\t' );
   if ( tab == std::string::npos ) return std::nullopt;
   try {
      return std::stoi( record.substr( 0, tab ) );
   } catch ( ... ) {
      return std::nullopt;
   }
}
} // namespace

DistributedScheduler::DistributedScheduler( SharedState& shared, int worker_id, size_t num_subpartitions )
   : shared_( shared ), worker_id_( worker_id ), num_subpartitions_( num_subpartitions ),
     claim_batch_( claim_batch_size() )
{}

void DistributedScheduler::set_peers( std::vector<PeerEndpoint> peers ) { peers_ = std::move( peers ); }

std::optional<Task> DistributedScheduler::try_local_pop()
{
   const std::lock_guard lock( local_mu_ );
   if ( local_.empty() ) return std::nullopt;
   Task t = std::move( local_.front() );
   local_.pop_front();
   return t;
}

void DistributedScheduler::push_local( Task task )
{
   const std::lock_guard lock( local_mu_ );
   local_.push_back( std::move( task ) );
}

std::optional<Task> DistributedScheduler::pop_stealable_tail()
{
   const std::lock_guard lock( local_mu_ );
   if ( local_.empty() ) return std::nullopt;
   Task t = std::move( local_.back() );
   local_.pop_back();
   return t;
}

std::optional<Task> DistributedScheduler::try_steal_tail()
{
   if ( !p2p_ || peers_.empty() ) return std::nullopt;
   auto order = peers_;
   std::shuffle( order.begin(), order.end(), rng_ );
   const size_t attempts = std::min<size_t>( 3, order.size() );
   for ( size_t i = 0; i < attempts; ++i ) {
      auto stolen = p2p_->try_steal( order[i] );
      if ( !stolen ) continue;
      if ( stolen->type != TaskType::Aggregate ) return stolen;
      // The victim shed this partition back to pending; claim it for ourselves.
      // The reply is only a hint, so if a peer grabbed it first (Conflict ->
      // empty optional) we simply move on to the next attempt.
      auto claimed = try_claim_key( pending_aggregate_key( stolen->partition_id ),
                                    claim_aggregate_key( stolen->partition_id ) );
      if ( claimed && *claimed ) return *claimed;
   }
   return std::nullopt;
}

int64_t DistributedScheduler::now_ms()
{
   return std::chrono::duration_cast<std::chrono::milliseconds>( std::chrono::system_clock::now().time_since_epoch() )
      .count();
}

std::string DistributedScheduler::make_claim_value() const { return make_claim_value_for( worker_id_ ); }

std::string DistributedScheduler::make_claim_value_for( int worker_id ) const
{
   const int64_t issued = now_ms();
   const int64_t until = issued + static_cast<int64_t>( lease_ttl_seconds() ) * 1000;
   return format_claim_value( worker_id, issued, until );
}

Result<std::optional<Task>> DistributedScheduler::try_claim_key( const std::string& pending_key,
                                                                 const std::string& claim_key )
{
   auto pending = shared_.get( pending_key );
   if ( !pending ) {
      if ( pending.error().kind == Error::Kind::Io ) return std::optional<Task> {};
      return Err( std::move( pending ).error() );
   }
   auto task = decode_task( *pending );
   if ( !task ) return Err( std::move( task ).error() );

   if ( auto claim = shared_.put_if_absent( claim_key, make_claim_value() ); !claim ) {
      if ( claim.error().kind == Error::Kind::Conflict ) return std::optional<Task> {};
      return Err( std::move( claim ).error() );
   }
   if ( auto r = shared_.remove( pending_key ); !r ) return Err( std::move( r ).error() );
   return std::optional<Task> { std::move( *task ) };
}

Result<size_t> DistributedScheduler::claim_pending_batch( size_t max )
{
   if ( max == 0 ) return size_t { 0 };
   auto keys = shared_.list( pending_aggregate_prefix() );
   if ( !keys ) return Err( std::move( keys ).error() );
   std::sort( keys->begin(), keys->end() );
   size_t claimed = 0;
   for ( const auto& pending_key : *keys ) {
      if ( claimed >= max ) break;
      const auto dot = pending_key.rfind( '.' );
      if ( dot == std::string::npos ) continue;
      size_t pid = 0;
      try {
         pid = static_cast<size_t>( std::stoull( pending_key.substr( dot + 1 ) ) );
      } catch ( ... ) {
         continue;
      }
      if ( shared_.get( done_aggregate_key( pid ) ) ) continue;
      auto task = try_claim_key( pending_key, claim_aggregate_key( pid ) );
      if ( !task ) return Err( std::move( task ).error() );
      if ( *task ) {
         push_local( std::move( **task ) );
         ++claimed;
      }
   }
   return claimed;
}

Result<> DistributedScheduler::renew_claim( const Task& task )
{
   if ( task.type != TaskType::Aggregate ) return {};
   const auto key = claim_aggregate_key( task.partition_id );
   const std::lock_guard lock( claim_mu_ );
   auto current = shared_.get_with_etag( key );
   if ( !current ) return Err( std::move( current ).error() );
   // Only refresh a lease we still hold: if the claim was handed off to a peer
   // (or reclaimed) we must not stomp the new owner's lease.
   if ( claim_owner( current->data ) != worker_id_ ) return {};
   return shared_.put_if_match( key, make_claim_value(), current->etag );
}

Result<> DistributedScheduler::renew_owned( const std::optional<Task>& current )
{
   if ( current ) (void)renew_claim( *current );
   std::vector<Task> pending;
   {
      const std::lock_guard lock( local_mu_ );
      pending.assign( local_.begin(), local_.end() );
   }
   for ( const auto& task : pending ) (void)renew_claim( task );
   return {};
}

Result<> DistributedScheduler::release_claim( const Task& task )
{
   if ( task.type != TaskType::Aggregate ) return {};
   return shared_.remove( claim_aggregate_key( task.partition_id ) );
}

Result<> DistributedScheduler::mark_aggregate_done( const Task& task )
{
   if ( task.type != TaskType::Aggregate ) return Err( Error::protocol( "not aggregate task" ) );
   if ( auto r = shared_.put_if_absent( done_aggregate_key( task.partition_id ), "" ); !r ) {
      if ( r.error().kind != Error::Kind::Conflict ) return Err( std::move( r ).error() );
   }
   return release_claim( task );
}

Result<> DistributedScheduler::shed_to_pending( const Task& task )
{
   if ( task.type != TaskType::Aggregate ) return {};
   const std::lock_guard lock( claim_mu_ );
   // Republish to pending *first* so the task is recoverable from the global
   // queue before we relinquish our claim. Ordering it this way means a lost
   // steal reply just leaves the task re-claimable (by the thief on its next
   // batch claim, or any peer) instead of orphaning it until the lease expires.
   const auto pending_key = pending_aggregate_key( task.partition_id );
   const std::string payload = encode_aggregate( task.partition_id, task.num_subpartitions, task.url );
   if ( auto r = shared_.put_if_absent( pending_key, payload ); !r && r.error().kind != Error::Kind::Conflict )
      return Err( std::move( r ).error() );
   return shared_.remove( claim_aggregate_key( task.partition_id ) );
}

std::optional<Task> DistributedScheduler::acquire_next()
{
   if ( auto t = try_local_pop() ) return t;

   auto claimed = claim_pending_batch( claim_batch_ );
   if ( !claimed ) return std::nullopt;
   if ( *claimed > 0 ) {
      idle_backoff_ms_ = 50;
      return try_local_pop();
   }

   // Global pending queue is drained; rebalance by stealing the tail of a peer's
   // remaining batch before backing off.
   if ( auto t = try_steal_tail() ) return t;

   std::this_thread::sleep_for( std::chrono::milliseconds( idle_backoff_ms_ ) );
   idle_backoff_ms_ = std::min( idle_backoff_ms_ * 2, 500 );
   return std::nullopt;
}
