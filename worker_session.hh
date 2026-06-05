#pragma once

#include "CurlEasyPtr.h"
#include "shared_state.hh"
#include "socket.hh"

/// Run one coordinator session: hello/ack, optional hybrid aggregate phase,
/// then central merge dispatch (also used for full central mode).
void run_worker_session( TCPSocket& sock, CurlEasyPtr& curl, SharedState& shared );
