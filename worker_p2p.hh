#pragma once

#include "address.hh"
#include "result.hh"
#include "scheduler_protocol.hh"
#include "socket.hh"
#include "task.hh"
#include "wire_format.hh"

#include <atomic>
#include <optional>
#include <string>
#include <thread>

class DistributedScheduler;

/// P2P steal RPC: single-task steals from peer deques.
class WorkerP2P
{
public:
   WorkerP2P() = default;
   ~WorkerP2P();

   WorkerP2P( const WorkerP2P& ) = delete;
   WorkerP2P& operator=( const WorkerP2P& ) = delete;

   [[nodiscard]] Result<> start_listener( std::string host, std::string port, DistributedScheduler* scheduler );
   void stop_listener();

   /// Update the scheduler the serve loop steals from (the scheduler is created
   /// only after the coordinator assigns a worker id, i.e. after the listener
   /// is already bound so we can advertise its real port).
   void set_scheduler( DistributedScheduler* scheduler ) { scheduler_.store( scheduler ); }

   /// Actual bound port (host byte order) as a string; empty if not listening.
   [[nodiscard]] std::string local_port() const;

   [[nodiscard]] std::optional<Task> try_steal( const PeerEndpoint& peer );

private:
   void serve_loop();

   std::atomic<bool> running_ { false };
   std::thread server_thread_;
   std::atomic<DistributedScheduler*> scheduler_ { nullptr };
   std::optional<TCPSocket> listener_;
};
