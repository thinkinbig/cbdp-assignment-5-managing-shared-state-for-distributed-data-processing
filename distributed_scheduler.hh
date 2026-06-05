#pragma once

#include "result.hh"
#include "scheduler_protocol.hh"
#include "shared_state.hh"
#include "task.hh"

#include <chrono>
#include <cstdint>
#include <deque>
#include <mutex>
#include <optional>
#include <random>
#include <string>
#include <vector>

class WorkerP2P;

/// Hybrid aggregate scheduler: local deque, peer steal, shared pending claim.
class DistributedScheduler
{
public:
   DistributedScheduler( SharedState& shared, int worker_id, size_t num_subpartitions );

   void set_peers( std::vector<PeerEndpoint> peers );
   void set_p2p( WorkerP2P* p2p ) { p2p_ = p2p; }
   [[nodiscard]] int worker_id() const { return worker_id_; }

   [[nodiscard]] std::optional<Task> try_local_pop();
   void push_local( Task task );
   [[nodiscard]] std::optional<Task> try_steal_tail();
   [[nodiscard]] std::optional<Task> pop_stealable_tail();

   /// Renew the lease on every claim this worker still owns: the task it is
   /// actively processing plus every task waiting in its steal deque. Tasks sit
   /// in the deque until a peer steals them or this worker drains them, so their
   /// leases must be kept alive or the coordinator would reclaim live work.
   [[nodiscard]] Result<> renew_claim( const Task& task );
   [[nodiscard]] Result<> renew_owned( const std::optional<Task>& current );
   [[nodiscard]] Result<> release_claim( const Task& task );
   [[nodiscard]] Result<> mark_aggregate_done( const Task& task );

   /// Shed a surplus task (popped from this worker's deque) back to the shared
   /// pending queue and drop our claim, so it is immediately re-claimable by any
   /// worker. This is the loss-free core of a steal: the task is republished
   /// *before* the claim is released, so even if the steal reply never reaches
   /// the thief the task is never lost and never double-executed.
   [[nodiscard]] Result<> shed_to_pending( const Task& task );

   [[nodiscard]] std::optional<Task> acquire_next();

   [[nodiscard]] static int64_t now_ms();
   [[nodiscard]] std::string make_claim_value() const;
   [[nodiscard]] std::string make_claim_value_for( int worker_id ) const;

private:
   [[nodiscard]] Result<std::optional<Task>> try_claim_key( const std::string& pending_key, const std::string& claim_key );
   /// Claim up to \p max pending partitions into the local steal deque; returns
   /// how many were claimed. A batch (rather than one at a time) is what gives
   /// peers genuine surplus to steal.
   [[nodiscard]] Result<size_t> claim_pending_batch( size_t max );

   SharedState& shared_;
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
