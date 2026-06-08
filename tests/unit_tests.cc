// Minimal assertion-based unit tests for the pure logic of the assignment:
// domain extraction, subpartition hashing, task encode/decode, shared state,
// domain-count reduce, job dispatch, line streaming, and merge phase.

#include "domain.hh"
#include "domain_counts.hh"
#include "job_queue.hh"
#include "line_stream.hh"
#include "query_phases.hh"
#include "protocol/framed_session.hh"
#include "protocol/scheduler_messages.hh"
#include "protocol/task.hh"
#include "scheduler_keys.hh"
#include "shared_state.hh"
#include "state_keys.hh"

#include <arpa/inet.h>

#include <cstring>
#include <filesystem>
#include <iostream>
#include <string>
#include <variant>
#include <unordered_map>
#include <vector>

namespace {
int failures = 0;

#define CHECK( cond )                                                                                  \
   do {                                                                                                \
      if ( !( cond ) ) {                                                                               \
         std::cerr << "FAIL: " << #cond << " (" << __FILE__ << ":" << __LINE__ << ")" << std::endl;    \
         ++failures;                                                                                   \
      }                                                                                                \
   } while ( 0 )

void test_get_domain()
{
   CHECK( getDomain( "http://smeshariki.ru/page11/num-1" ) == "smeshariki.ru" );
   CHECK( getDomain( "https://go.mail/foo?x=1" ) == "go.mail" );
   CHECK( getDomain( "http://go.mail" ) == "go.mail" );
   CHECK( getDomain( "http:%2F%2Fwwww.ukr" ) == "http:%2F%2Fwwww.ukr" );
   CHECK( getDomain( "state=19945206" ) == "state=19945206" );
}

void test_subpartition_stable_and_in_range()
{
   for ( size_t n : { 1u, 3u, 16u, 100u } ) {
      auto a = subpartition_of( "yandex.ru", n );
      auto b = subpartition_of( "yandex.ru", n );
      CHECK( a == b );
      CHECK( a < n );
   }
   CHECK( subpartition_of( "a.com", 16 ) != subpartition_of( "z.com", 16 )
          || subpartition_of( "b.com", 16 ) != subpartition_of( "y.com", 16 ) );
}

void test_task_encode_decode()
{
   auto agg = decode_task( encode_aggregate( 7, 16, "file:///data/test.03.csv" ) );
   CHECK( static_cast<bool>( agg ) );
   CHECK( agg->type == TaskType::Aggregate );
   CHECK( agg->partition_id == 7 );
   CHECK( agg->num_subpartitions == 16 );
   CHECK( agg->url == "file:///data/test.03.csv" );

   auto mrg = decode_task( encode_merge( 5 ) );
   CHECK( static_cast<bool>( mrg ) );
   CHECK( mrg->type == TaskType::Merge );
   CHECK( mrg->subpartition == 5 );

   CHECK( !decode_task( "X\t1" ) );
}

void test_state_keys()
{
   CHECK( aggregated_key( 3, 7 ) == "aggregated.3.7" );
   CHECK( aggregated_prefix( 3 ) == "aggregated.3." );
   CHECK( top25_key( 3 ) == "top25.3" );
   CHECK( top_k == 25 );
}

void test_domain_counts()
{
   std::unordered_map<std::string, uint64_t> merged;
   parse_counts( "a.com\t2\nb.com\t1\n", merged );
   parse_counts( "a.com\t3\nc.com\t5\n", merged );
   CHECK( merged["a.com"] == 5 );
   CHECK( merged["b.com"] == 1 );
   CHECK( merged["c.com"] == 5 );

   merged["z.com"] = 5;
   merged["a.com"] = 5;
   merged["m.com"] = 6;
   auto top = top_by_count( merged, 2 );
   CHECK( top.size() == 2 );
   CHECK( top[0].first == "m.com" && top[0].second == 6 );
   CHECK( top[1].first == "a.com" && top[1].second == 5 ); // tie-break by domain asc

   const std::vector<std::string> blobs { "x.com\t1\n", "y.com\t2\nx.com\t1\n" };
   auto merged_top = merge_and_top_k( blobs, 2 );
   CHECK( merged_top.size() == 2 );
   CHECK( merged_top[0].first == "x.com" && merged_top[0].second == 2 );
   CHECK( merged_top[1].first == "y.com" && merged_top[1].second == 2 );
}

void test_line_stream_chunk_boundaries()
{
   std::vector<std::string> lines;
   const char* data = "row1\npartial";
   const char* data2 = "_line\nrow3";
   auto r = for_each_line_from_chunks(
      [&]( auto&& on_chunk ) {
         on_chunk( std::string_view { data, std::strlen( data ) } );
         on_chunk( std::string_view { data2, std::strlen( data2 ) } );
      },
      [&]( std::string_view line ) { lines.emplace_back( line ); } );
   CHECK( static_cast<bool>( r ) );
   CHECK( lines.size() == 3 );
   CHECK( lines[0] == "row1" );
   CHECK( lines[1] == "partial_line" );
   CHECK( lines[2] == "row3" );
}

void test_job_queue_barrier()
{
   const std::vector<std::string> urls { "u0", "u1" };
   JobQueue q( urls, 2 );

   CHECK( q.phase() == JobQueue::Phase::Aggregate );
   auto j0 = q.checkout( 1 );
   CHECK( j0 && j0->type == TaskType::Aggregate && j0->partition_id == 0 );
   auto j1 = q.checkout( 2 );
   CHECK( j1 && j1->partition_id == 1 );
   CHECK( !q.checkout( 3 ) ); // none left pending, both inflight

   q.complete( 1 );
   CHECK( q.phase() == JobQueue::Phase::Aggregate );
   q.complete( 2 );
   CHECK( q.phase() == JobQueue::Phase::Merge );

   auto m0 = q.checkout( 1 );
   CHECK( m0 && m0->type == TaskType::Merge && m0->subpartition == 0 );
   q.reclaim( 1 );
   auto m1 = q.checkout( 2 );
   CHECK( m1 && m1->subpartition == 1 ); // reclaimed M0 sits behind pending M1
   q.complete( 2 );

   auto m0_retry = q.checkout( 1 );
   CHECK( m0_retry && m0_retry->subpartition == 0 );
   q.complete( 1 );
   CHECK( q.phase() == JobQueue::Phase::Done );
   CHECK( q.done() );
}

void test_shared_state_round_trip()
{
   const auto dir = std::filesystem::temp_directory_path() / "cbdp_unit_test_state";
   LocalFileSharedState shared( dir.string() );
   CHECK( static_cast<bool>( shared.reset() ) );

   CHECK( static_cast<bool>( shared.put( aggregated_key( 0, 0 ), "go.mail\t3\n" ) ) );
   CHECK( static_cast<bool>( shared.put( aggregated_key( 0, 1 ), "go.mail\t2\nvk.com\t1\n" ) ) );
   CHECK( static_cast<bool>( shared.put( aggregated_key( 1, 0 ), "yandex.ru\t5\n" ) ) );
   CHECK( static_cast<bool>( shared.put( top25_key( 0 ), "ignore me\t1\n" ) ) );

   auto blob = shared.get( aggregated_key( 0, 0 ) );
   CHECK( static_cast<bool>( blob ) );
   CHECK( *blob == "go.mail\t3\n" );

   auto keys0 = shared.list( aggregated_prefix( 0 ) );
   CHECK( static_cast<bool>( keys0 ) );
   CHECK( keys0->size() == 2 );

   auto keys_all = shared.list( "aggregated." );
   CHECK( static_cast<bool>( keys_all ) );
   CHECK( keys_all->size() == 3 );

   CHECK( !shared.get( "does.not.exist" ) );

   CHECK( static_cast<bool>( shared.reset() ) );
   auto after = shared.list( "aggregated." );
   CHECK( static_cast<bool>( after ) );
   CHECK( after->empty() );

   std::error_code ec;
   std::filesystem::remove_all( dir, ec );
}

void test_shared_state_conditional_ops()
{
   const auto dir = std::filesystem::temp_directory_path() / "cbdp_unit_test_cond";
   LocalFileSharedState shared( dir.string() );
   CHECK( static_cast<bool>( shared.reset() ) );

   CHECK( static_cast<bool>( shared.put_if_absent( "claim.A.0", "worker1\t1\t2" ) ) );
   auto conflict = shared.put_if_absent( "claim.A.0", "worker2\t3\t4" );
   CHECK( !conflict );
   CHECK( conflict.error().kind == Error::Kind::Conflict );

   auto with_etag = shared.get_with_etag( "claim.A.0" );
   CHECK( static_cast<bool>( with_etag ) );
   CHECK( with_etag->data == "worker1\t1\t2" );
   CHECK( !with_etag->etag.empty() );

   CHECK( static_cast<bool>( shared.put_if_match( "claim.A.0", "worker1\t9\t10", with_etag->etag ) ) );
   auto stale = shared.put_if_match( "claim.A.0", "bad", with_etag->etag );
   CHECK( !stale );
   CHECK( stale.error().kind == Error::Kind::Conflict );

   CHECK( static_cast<bool>( shared.remove( "claim.A.0" ) ) );
   CHECK( !shared.get( "claim.A.0" ) );

   std::error_code ec;
   std::filesystem::remove_all( dir, ec );
}

void test_scheduler_protocol_parse()
{
   const auto hello_line = encode_hello( Hello { .mode = "hybrid", .p2p_host = "10.0.0.1", .p2p_port = "5555" } );
   auto hello = parse_hello( hello_line );
   CHECK( static_cast<bool>( hello ) );
   CHECK( hello->mode == "hybrid" );
   CHECK( hello->protocol_version == scheduler_protocol_version );
   CHECK( hello->p2p_host == "10.0.0.1" );
   CHECK( hello->p2p_port == "5555" );

   const auto ack_line = encode_hello_ack( HelloAck { 3, 42, "aggregate", { { "h1", "111" }, { "h2", "222" } } } );
   auto ack = parse_hello_ack( ack_line );
   CHECK( static_cast<bool>( ack ) );
   CHECK( ack->worker_id == 3 );
   CHECK( ack->epoch == 42 );
   CHECK( ack->phase == "aggregate" );
   CHECK( ack->peers.size() == 2 );

   auto phase = parse_phase_push( "PHASE\t7\tmerge" );
   CHECK( static_cast<bool>( phase ) );
   CHECK( phase->epoch == 7 );
   CHECK( phase->phase == "merge" );

   auto done = parse_done_aggregate( "DONE\tA\t7\t9" );
   CHECK( static_cast<bool>( done ) );
   CHECK( done->epoch == 7 );
   CHECK( done->partition_id == 9 );

   auto hb = parse_heartbeat( "HEARTBEAT\t5\t11" );
   CHECK( static_cast<bool>( hb ) );
   CHECK( hb->worker_id == 5 );
   CHECK( hb->epoch == 11 );
}

void test_parse_wire_message_dispatch()
{
   auto hello = parse_wire_message( encode_hello( Hello { .mode = "central", .p2p_host = "127.0.0.1", .p2p_port = "0" } ) );
   CHECK( static_cast<bool>( hello ) );
   CHECK( std::holds_alternative<Hello>( *hello ) );

   auto assignment = parse_wire_message( encode_aggregate( 1, 16, "file://x.csv" ) );
   CHECK( static_cast<bool>( assignment ) );
   CHECK( std::holds_alternative<Task>( *assignment ) );
   CHECK( std::get<Task>( *assignment ).partition_id == 1 );

   auto result = parse_wire_message( "12345" );
   CHECK( static_cast<bool>( result ) );
   CHECK( std::holds_alternative<JobResult>( *result ) );
   CHECK( std::get<JobResult>( *result ).count == 12345 );

   CHECK( classify_wire_message( "PHASE\t1\tmerge" ) == WireMessageKind::PhasePush );
   CHECK( is_coordinator_to_worker_control( "PHASE\t1\tmerge" ) );
   CHECK( !is_coordinator_to_worker_control( "DONE\tA\t1\t2" ) );
}

void test_framed_session_decode()
{
   FramedSession session;
   const std::string payload = "PHASE\t2\tmerge";
   const uint32_t netlen = htonl( static_cast<uint32_t>( payload.size() ) );
   std::string chunk( 4, '\0' );
   std::memcpy( chunk.data(), &netlen, sizeof( netlen ) );
   chunk += payload.substr( 0, 2 );

   session.append( chunk );
   auto partial = session.pop_frame();
   CHECK( static_cast<bool>( partial ) );
   CHECK( !*partial );

   session.append( payload.substr( 2 ) );
   auto ready = session.pop_frame();
   CHECK( static_cast<bool>( ready ) );
   CHECK( static_cast<bool>( *ready ) );
   CHECK( **ready == payload );
}

void test_scheduler_keys_format()
{
   CHECK( pending_aggregate_key( 4 ) == "jobs.pending.A.4" );
   CHECK( claim_aggregate_key( 4 ) == "jobs.claim.A.4" );
   CHECK( done_aggregate_key( 4 ) == "jobs.done.A.4" );
   auto parsed = parse_scheduler_key_id( "jobs.done.A.4" );
   CHECK( parsed && *parsed == 4 );
   CHECK( !parse_scheduler_key_id( "jobs.done.A." ) );
   CHECK( !parse_scheduler_key_id( "jobs.done.A.bad" ) );
   CHECK( !parse_scheduler_key_id( "jobsdoneA4" ) );
   const auto leader = format_coord_leader_value( "coord-a", 17, 123456 );
   auto leader_parsed = parse_coord_leader_record( leader );
   CHECK( leader_parsed );
   CHECK( leader_parsed->leader_id == "coord-a" );
   CHECK( leader_parsed->epoch == 17 );
   CHECK( !coord_leader_lease_expired( leader, 123455 ) );
   CHECK( coord_leader_lease_expired( leader, 123457 ) );
   CHECK( format_claim_value( 2, 100, 200 ) == "2\t100\t200" );
}

void test_run_merge()
{
   const auto dir = std::filesystem::temp_directory_path() / "cbdp_unit_test_merge";
   LocalFileSharedState shared( dir.string() );
   CHECK( static_cast<bool>( shared.reset() ) );

   CHECK( static_cast<bool>( shared.put( aggregated_key( 2, 0 ), "a.com\t1\nb.com\t2\n" ) ) );
   CHECK( static_cast<bool>( shared.put( aggregated_key( 2, 1 ), "a.com\t3\nc.com\t5\n" ) ) );

   Task task;
   task.type = TaskType::Merge;
   task.subpartition = 2;
   auto r = run_merge( shared, task );
   CHECK( static_cast<bool>( r ) );
   CHECK( *r == 3 );

   auto top = shared.get( top25_key( 2 ) );
   CHECK( static_cast<bool>( top ) );
   CHECK( *top == "c.com\t5\na.com\t4\nb.com\t2\n" );

   std::error_code ec;
   std::filesystem::remove_all( dir, ec );
}

} // namespace

int main()
{
   test_get_domain();
   test_subpartition_stable_and_in_range();
   test_task_encode_decode();
   test_state_keys();
   test_domain_counts();
   test_line_stream_chunk_boundaries();
   test_job_queue_barrier();
   test_shared_state_round_trip();
   test_shared_state_conditional_ops();
   test_scheduler_protocol_parse();
   test_parse_wire_message_dispatch();
   test_framed_session_decode();
   test_scheduler_keys_format();
   test_run_merge();

   if ( failures == 0 ) {
      std::cout << "all unit tests passed" << std::endl;
      return 0;
   }
   std::cerr << failures << " unit test check(s) failed" << std::endl;
   return 1;
}
