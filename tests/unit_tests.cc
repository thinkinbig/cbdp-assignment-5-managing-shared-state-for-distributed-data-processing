// Minimal assertion-based unit tests for the pure logic of the assignment:
// domain extraction, subpartition hashing, task encode/decode, and the
// local-file shared-state backend. No network or libcurl involved.

#include "domain.hh"
#include "shared_state.hh"
#include "task.hh"

#include <filesystem>
#include <iostream>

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
   CHECK( getDomain( "http://go.mail" ) == "go.mail" ); // no trailing slash
   // No protocol -> whole value (matches expected result.txt rows).
   CHECK( getDomain( "http:%2F%2Fwwww.ukr" ) == "http:%2F%2Fwwww.ukr" );
   CHECK( getDomain( "state=19945206" ) == "state=19945206" );
}

void test_subpartition_stable_and_in_range()
{
   // Same domain always lands in the same bucket; different N still in range.
   for ( size_t n : { 1u, 3u, 16u, 100u } ) {
      auto a = subpartition_of( "yandex.ru", n );
      auto b = subpartition_of( "yandex.ru", n );
      CHECK( a == b );
      CHECK( a < n );
   }
   // Distinct domains should not all collapse to one bucket (sanity).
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

   CHECK( !decode_task( "X\t1" ) ); // unknown tag rejected
}

void test_shared_state_round_trip()
{
   const auto dir = std::filesystem::temp_directory_path() / "cbdp_unit_test_state";
   LocalFileSharedState shared( dir.string() );
   CHECK( static_cast<bool>( shared.reset() ) );

   CHECK( static_cast<bool>( shared.put( "aggregated.0.0", "go.mail\t3\n" ) ) );
   CHECK( static_cast<bool>( shared.put( "aggregated.0.1", "go.mail\t2\nvk.com\t1\n" ) ) );
   CHECK( static_cast<bool>( shared.put( "aggregated.1.0", "yandex.ru\t5\n" ) ) );
   CHECK( static_cast<bool>( shared.put( "top25.0", "ignore me\t1\n" ) ) );

   auto blob = shared.get( "aggregated.0.0" );
   CHECK( static_cast<bool>( blob ) );
   CHECK( *blob == "go.mail\t3\n" );

   auto keys0 = shared.list( "aggregated.0." );
   CHECK( static_cast<bool>( keys0 ) );
   CHECK( keys0->size() == 2 ); // does not match aggregated.1.* or top25.*

   auto keys_all = shared.list( "aggregated." );
   CHECK( static_cast<bool>( keys_all ) );
   CHECK( keys_all->size() == 3 );

   // Missing key is an error, not an exception.
   CHECK( !shared.get( "does.not.exist" ) );

   // reset() clears stale state.
   CHECK( static_cast<bool>( shared.reset() ) );
   auto after = shared.list( "aggregated." );
   CHECK( static_cast<bool>( after ) );
   CHECK( after->empty() );

   std::error_code ec;
   std::filesystem::remove_all( dir, ec );
}

} // namespace

int main()
{
   test_get_domain();
   test_subpartition_stable_and_in_range();
   test_task_encode_decode();
   test_shared_state_round_trip();

   if ( failures == 0 ) {
      std::cout << "all unit tests passed" << std::endl;
      return 0;
   }
   std::cerr << failures << " unit test check(s) failed" << std::endl;
   return 1;
}
