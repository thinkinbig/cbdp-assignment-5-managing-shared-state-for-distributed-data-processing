#pragma once

#include "protocol/task.hh"
#include "result.hh"

#include <optional>

/// Cold-path virtual seam between the P2P steal server (WorkerP2P, a single
/// compiled unit) and the templated DistributedScheduler. Only the three steal
/// operations cross this boundary; they run on the network path, so the one
/// indirect call here is irrelevant. The hot shared-state ops never touch it.
class StealInterface
{
public:
   virtual ~StealInterface() = default;

   /// Pop the tail of the local deque for a thief, or nullopt if empty.
   [[nodiscard]] virtual std::optional<Task> pop_stealable_tail() = 0;

   /// Return a task to the local deque (used when shedding fails).
   virtual void push_local( Task task ) = 0;

   /// Republish a stolen task to the shared pending queue and drop our claim.
   [[nodiscard]] virtual Result<> shed_to_pending( const Task& task ) = 0;
};
