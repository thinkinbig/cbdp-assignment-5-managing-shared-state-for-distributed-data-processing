#pragma once

#include "protocol/task.hh"

#include <deque>
#include <optional>
#include <string>
#include <unordered_map>
#include <vector>

/// Two-phase job dispatch with a barrier between phases.
///
/// Phase Aggregate: one job per input **Partition**.
/// All aggregation must finish before any merge starts, otherwise a merge could
/// read an incomplete set of **Domain Count Blobs**.
/// Phase Merge: one job per **Subpartition**.
class JobQueue
{
public:
   enum class Phase
   {
      Aggregate,
      Merge,
      Done
   };

   JobQueue( const std::vector<std::string>& urls, size_t num_subpartitions ) : num_subpartitions_( num_subpartitions )
   {
      for ( size_t i = 0; i < urls.size(); ++i ) {
         Task task;
         task.type = TaskType::Aggregate;
         task.partition_id = i;
         task.num_subpartitions = num_subpartitions;
         task.url = urls[i];
         pending_.push_back( std::move( task ) );
      }
   }

   [[nodiscard]] Phase phase() const noexcept { return phase_; }
   [[nodiscard]] bool done() const noexcept { return phase_ == Phase::Done; }

   /// Hand the next job for the current phase to \p worker_id, or nullopt if the
   /// phase has no pending work yet (worker should idle until the barrier opens).
   [[nodiscard]] std::optional<Task> checkout( int worker_id )
   {
      if ( pending_.empty() ) return std::nullopt;
      Task job = std::move( pending_.front() );
      pending_.pop_front();
      inflight_.insert_or_assign( worker_id, job );
      return job;
   }

   /// A worker completed its job; advance the phase if this drained it.
   void complete( int worker_id )
   {
      inflight_.erase( worker_id );
      maybe_advance();
   }

   /// A worker vanished or a send failed: requeue its in-flight job (the work is
   /// idempotent, so a retry simply overwrites the same shared-state blobs).
   void reclaim( int worker_id )
   {
      if ( auto it = inflight_.find( worker_id ); it != inflight_.end() ) {
         pending_.push_back( std::move( it->second ) );
         inflight_.erase( it );
      }
   }

   /// Hybrid coordinator path: enqueue merge jobs after the aggregate barrier.
   void open_merge_phase()
   {
      if ( phase_ != Phase::Aggregate ) return;
      phase_ = Phase::Merge;
      pending_.clear();
      inflight_.clear();
      for ( size_t k = 0; k < num_subpartitions_; ++k ) {
         Task task;
         task.type = TaskType::Merge;
         task.subpartition = k;
         pending_.push_back( std::move( task ) );
      }
   }

private:
   void maybe_advance()
   {
      if ( !pending_.empty() || !inflight_.empty() ) return;
      if ( phase_ == Phase::Aggregate ) {
         phase_ = Phase::Merge;
         for ( size_t k = 0; k < num_subpartitions_; ++k ) {
            Task task;
            task.type = TaskType::Merge;
            task.subpartition = k;
            pending_.push_back( std::move( task ) );
         }
      } else if ( phase_ == Phase::Merge ) {
         phase_ = Phase::Done;
      }
   }

   size_t num_subpartitions_;
   Phase phase_ = Phase::Aggregate;
   std::deque<Task> pending_;
   std::unordered_map<int, Task> inflight_;
};
