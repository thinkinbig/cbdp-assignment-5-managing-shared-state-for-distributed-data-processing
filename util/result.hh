#pragma once

#include <cerrno>
#include <exception>
#include <string>
#include <string_view>
#include <system_error>
#include <type_traits>
#include <utility>

/// Tagged error type carried by `Result`. `Kind` distinguishes the layer that
/// failed so callers can branch on category without parsing `message`.
struct Error {
   enum class Kind {
      Io,         ///< syscall / socket / libcurl failure (exception from util/)
      Protocol,   ///< wire-format violation (oversized frame, bad framing)
      Parse,      ///< payload contents could not be interpreted
      Conflict,   ///< conditional write failed (key exists / etag mismatch)
   };

   Kind kind;
   std::string message;

   static Error io( std::string msg ) { return { Kind::Io, std::move( msg ) }; }
   static Error protocol( std::string msg ) { return { Kind::Protocol, std::move( msg ) }; }
   static Error parse( std::string msg ) { return { Kind::Parse, std::move( msg ) }; }
   static Error conflict( std::string msg ) { return { Kind::Conflict, std::move( msg ) }; }

   [[nodiscard]] const char* kind_str() const noexcept
   {
      switch ( kind ) {
         case Kind::Io: return "io";
         case Kind::Protocol: return "protocol";
         case Kind::Parse: return "parse";
         case Kind::Conflict: return "conflict";
      }
      return "unknown";
   }
};

namespace detail {
/// Tag wrapper produced by `Err(...)`. Disambiguates the error-construction
/// path from the value-construction path of `Result<T>`.
struct Unexpected {
   Error error;
};
}   // namespace detail

/// `Result<T>` is the project-wide error channel. Default `T = void` matches
/// the common "operation succeeded, no value" case.
///
/// Hand-rolled `std::expected`-like type: same surface (`operator bool`,
/// `operator*`, `operator->`, `error()`) so callers don't change.
template <typename T = void>
class Result {
   bool has_value_;
   union {
      T value_;
      Error error_;
   };

public:
   Result() : has_value_( true ), value_() {}

   Result( T v ) : has_value_( true ), value_( std::move( v ) ) {}

   Result( detail::Unexpected u ) : has_value_( false ), error_( std::move( u.error ) ) {}

   Result( const Result& other ) : has_value_( other.has_value_ )
   {
      if ( has_value_ ) {
         ::new ( static_cast<void*>( &value_ ) ) T( other.value_ );
      } else {
         ::new ( static_cast<void*>( &error_ ) ) Error( other.error_ );
      }
   }

   Result( Result&& other ) noexcept( std::is_nothrow_move_constructible_v<T> )
      : has_value_( other.has_value_ )
   {
      if ( has_value_ ) {
         ::new ( static_cast<void*>( &value_ ) ) T( std::move( other.value_ ) );
      } else {
         ::new ( static_cast<void*>( &error_ ) ) Error( std::move( other.error_ ) );
      }
   }

   ~Result() { destroy(); }

   Result& operator=( const Result& other )
   {
      if ( this == &other ) return *this;
      destroy();
      has_value_ = other.has_value_;
      if ( has_value_ ) {
         ::new ( static_cast<void*>( &value_ ) ) T( other.value_ );
      } else {
         ::new ( static_cast<void*>( &error_ ) ) Error( other.error_ );
      }
      return *this;
   }

   Result& operator=( Result&& other ) noexcept( std::is_nothrow_move_constructible_v<T> )
   {
      if ( this == &other ) return *this;
      destroy();
      has_value_ = other.has_value_;
      if ( has_value_ ) {
         ::new ( static_cast<void*>( &value_ ) ) T( std::move( other.value_ ) );
      } else {
         ::new ( static_cast<void*>( &error_ ) ) Error( std::move( other.error_ ) );
      }
      return *this;
   }

   [[nodiscard]] explicit operator bool() const noexcept { return has_value_; }
   [[nodiscard]] bool has_value() const noexcept { return has_value_; }

   T& operator*() & noexcept { return value_; }
   const T& operator*() const& noexcept { return value_; }
   T&& operator*() && noexcept { return std::move( value_ ); }

   T* operator->() noexcept { return &value_; }
   const T* operator->() const noexcept { return &value_; }

   Error& error() & noexcept { return error_; }
   const Error& error() const& noexcept { return error_; }
   Error&& error() && noexcept { return std::move( error_ ); }

private:
   void destroy() noexcept
   {
      if ( has_value_ ) {
         value_.~T();
      } else {
         error_.~Error();
      }
   }
};

/// Void specialization: success carries no payload, so we only need to track
/// whether an error is present.
template <>
class Result<void> {
   bool has_value_;
   // Use aligned storage so the Error is only alive when `!has_value_`.
   alignas( Error ) unsigned char error_storage_[sizeof( Error )];

   Error* error_ptr() noexcept { return reinterpret_cast<Error*>( &error_storage_ ); }
   const Error* error_ptr() const noexcept { return reinterpret_cast<const Error*>( &error_storage_ ); }

public:
   Result() noexcept : has_value_( true ) {}

   Result( detail::Unexpected u ) : has_value_( false )
   {
      ::new ( static_cast<void*>( error_ptr() ) ) Error( std::move( u.error ) );
   }

   Result( const Result& other ) : has_value_( other.has_value_ )
   {
      if ( !has_value_ ) {
         ::new ( static_cast<void*>( error_ptr() ) ) Error( *other.error_ptr() );
      }
   }

   Result( Result&& other ) noexcept : has_value_( other.has_value_ )
   {
      if ( !has_value_ ) {
         ::new ( static_cast<void*>( error_ptr() ) ) Error( std::move( *other.error_ptr() ) );
      }
   }

   ~Result()
   {
      if ( !has_value_ ) error_ptr()->~Error();
   }

   Result& operator=( const Result& other )
   {
      if ( this == &other ) return *this;
      if ( !has_value_ ) error_ptr()->~Error();
      has_value_ = other.has_value_;
      if ( !has_value_ ) {
         ::new ( static_cast<void*>( error_ptr() ) ) Error( *other.error_ptr() );
      }
      return *this;
   }

   Result& operator=( Result&& other ) noexcept
   {
      if ( this == &other ) return *this;
      if ( !has_value_ ) error_ptr()->~Error();
      has_value_ = other.has_value_;
      if ( !has_value_ ) {
         ::new ( static_cast<void*>( error_ptr() ) ) Error( std::move( *other.error_ptr() ) );
      }
      return *this;
   }

   [[nodiscard]] explicit operator bool() const noexcept { return has_value_; }
   [[nodiscard]] bool has_value() const noexcept { return has_value_; }

   Error& error() & noexcept { return *error_ptr(); }
   const Error& error() const& noexcept { return *error_ptr(); }
   Error&& error() && noexcept { return std::move( *error_ptr() ); }
};

inline detail::Unexpected Err( Error e ) { return detail::Unexpected { std::move( e ) }; }

/// Build an `Io` error from a failed syscall: `"<attempt>: <strerror(err)>"`.
/// Matches the message format previously produced by `unix_error`/`tagged_error`.
inline Error make_errno_error( std::string_view attempt, int err )
{
   return Error::io( std::string( attempt ) + ": " + std::system_category().message( err ) );
}

inline Error make_errno_error( std::string_view attempt )
{
   return make_errno_error( attempt, errno );
}

/// Wrap a callable that may throw a `std::exception` (e.g. anything from
/// `util/` that calls `CheckSystemCall`) and lift its outcome into a
/// `Result`. This is the single bridge between the exception world (util/)
/// and the Result world (application code).
template <typename F>
auto try_io( F&& fn ) -> Result<std::invoke_result_t<F>>
{
   using R = std::invoke_result_t<F>;
   try {
      if constexpr ( std::is_void_v<R> ) {
         std::forward<F>( fn )();
         return {};
      } else {
         return std::forward<F>( fn )();
      }
   } catch ( const std::exception& e ) {
      return Err( Error::io( e.what() ) );
   }
}
