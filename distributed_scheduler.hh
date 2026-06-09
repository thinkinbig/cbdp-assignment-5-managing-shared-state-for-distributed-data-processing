#pragma once

#include "scheduler_keys.hh"
#include "shared_state_base.hh"
#include "steal_interface.hh"
#include "protocol/scheduler_messages.hh"
#include "protocol/task.hh"
#include "result.hh"

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <deque>
#include <mutex>
#include <optional>
#include <random>
#include <string>
#include <thread>
#include <vector>

class WorkerP2P;

namespace detail {
[[nodiscard]] inline size_t claim_batch_size()
{
   if ( const char* s = std::getenv( "CBDP_CLAIM_BATCH" ); s && *s ) {
      if ( const long v = std::strtol( s, nullptr, 10 ); v > 0 ) return static_cast<size_t>( v );
   }
   return 8;
}
} // namespace detail

/// Hybrid aggregate scheduler: local deque, peer steal, shared pending claim.
/// Templated on the shared-state backend so its ops dispatch statically; only
/// the three steal hooks are exposed through StealInterface for WorkerP2P.
template<AtomicSharedStateLike S>
class DistributedScheduler : public StealInterface
{
public:
   DistributedScheduler( S& shared, int worker_id, size_t num_subpartitions )
      : shared_( shared ), worker_id_( worker_id ), num_subpartitions_( num_subpartitions ),
        claim_batch_( detail::claim_batch_size() )
   {}

   void set_peers( std::vector<PeerEndpoint> peers ) { peers_ = std::move( peers ); }
   void set_p2p( WorkerP2P* p2p ) { p2p_ = p2p; }
   [[nodiscard]] int worker_id() const { return worker_id_; }

   [[nodiscard]] std::optional<Task> try_local_pop()
   {
      const std::lock_guard lock( local_mu_ );
      if ( local_.empty() ) return std::nullopt;
      Task t = std::move( local_.front() );
      local_.pop_front();
      return t;
   }

   void push_local( Task task ) override
   {
      const std::lock_guard lock( local_mu_ );
      local_.push_back( std::move( task ) );
   }

   [[nodiscard]] std::optional<Task> pop_stealable_tail() override
   {
      const std::lock_guard lock( local_mu_ );
      if ( local_.empty() ) return std::nullopt;
      Task t = std::move( local_.back() );
      local_.pop_back();
      return t;
   }

   [[nodiscard]] std::optional<Task> try_steal_tail();

   /// Renew the lease on every claim this worker still owns: the task it is
   /// actively processing plus every task waiting in its steal deque. Tasks sit
   /// in the deque until a peer steals them or this worker drains them, so their
   /// leases must be kept alive or the coordinator would reclaim live work.
   [[nodiscard]] Result<> renew_claim( const Task& task )
   {
      if ( task.type != TaskType::Aggregate ) return {};
      const auto key = claim_aggregate_key( task.partition_id );
      const std::lock_guard lock( claim_mu_ );
      auto current = shared_.get_with_etag( key );
      if ( !current ) return Err( std::move( current ).error() );
      // Only refresh a lease we still hold: if the claim was handed off to a peer
      // (or reclaimed) we must not stomp the new owner's lease.
      if ( claim_owner_id( current->data ) != worker_id_ ) return {};
      return shared_.put_if_match( key, make_claim_value(), current->etag );
   }

   [[nodiscard]] Result<> renew_owned( const std::optional<Task>& current )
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

   [[nodiscard]] Result<> release_claim( const Task& task )
   {
      if ( task.type != TaskType::Aggregate ) return {};
      return shared_.remove( claim_aggregate_key( task.partition_id ) );
   }

   [[nodiscard]] Result<> mark_aggregate_done( const Task& task )
   {
      if ( task.type != TaskType::Aggregate ) return Err( Error::protocol( "not aggregate task" ) );
      if ( auto r = shared_.put_if_absent( done_aggregate_key( task.partition_id ), "" ); !r ) {
         if ( r.error().kind != Error::Kind::Conflict ) return Err( std::move( r ).error() );
      }
      return release_claim( task );
   }

   /// Shed a surplus task (popped from this worker's deque) back to the shared
   /// pending queue and drop our claim, so it is immediately re-claimable by any
   /// worker. This is the loss-free core of a steal: the task is republished
   /// *before* the claim is released, so even if the steal reply never reaches
   /// the thief the task is never lost and never double-executed.
   [[nodiscard]] Result<> shed_to_pending( const Task& task ) override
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

   [[nodiscard]] std::optional<Task> acquire_next()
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

   [[nodiscard]] std::string make_claim_value() const { return make_fresh_claim_value( worker_id_ ); }

private:
   [[nodiscard]] Result<std::optional<Task>> try_claim_key( const std::string& pending_key,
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

   /// Claim up to \p max pending partitions into the local steal deque; returns
   /// how many were claimed. A batch (rather than one at a time) is what gives
   /// peers genuine surplus to steal.
   [[nodiscard]] Result<size_t> claim_pending_batch( size_t max )
   {
      if ( max == 0 ) return size_t { 0 };
      auto keys = shared_.list( pending_aggregate_prefix() );
      if ( !keys ) return Err( std::move( keys ).error() );
      std::sort( keys->begin(), keys->end() );
      size_t claimed = 0;
      for ( const auto& pending_key : *keys ) {
         if ( claimed >= max ) break;
         const auto pid = parse_scheduler_key_id( pending_key );
         if ( !pid ) continue;
         if ( shared_.get( done_aggregate_key( *pid ) ) ) continue;
         auto task = try_claim_key( pending_key, claim_aggregate_key( *pid ) );
         if ( !task ) return Err( std::move( task ).error() );
         if ( *task ) {
            push_local( std::move( **task ) );
            ++claimed;
         }
      }
      return claimed;
   }

   S& shared_;
   int worker_id_;
   size_t num_subpartitions_;
   std::mutex local_mu_;
   std::deque<Task> local_;
   std::mutex claim_mu_; // serializes claim renew/handoff so transfers are atomic vs. renewals
   std::vector<PeerEndpoint> peers_;
   WorkerP2P* p2p_ = nullptr;
   std::mt19937 rng_ { std::random_device {}() };
   int idle_backoff_ms_ = 50;
   size_t claim_batch_;
};

// try_steal_tail dereferences WorkerP2P, whose full definition depends on this
// header; define it after WorkerP2P is complete.
#include "worker_p2p.hh"

template<AtomicSharedStateLike S>
std::optional<Task> DistributedScheduler<S>::try_steal_tail()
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
