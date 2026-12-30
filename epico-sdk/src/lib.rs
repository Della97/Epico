//! # epico-sdk
//!
//! Developer SDK for epico stage functions. One macro, no boilerplate.
//!
//! ## Quick example
//!
//! Marked `ignore`: `stage!` expands `wit_bindgen::generate!`, which needs the
//! per-stage `wit/` directory that only exists inside a generated stage crate,
//! so this snippet cannot compile as a doctest.
//!
//! ```ignore
//! use epico_sdk::stage;
//!
//! stage! {
//!     fn normalize(ev: Reading) -> Reading {
//!         Reading { value: ev.value.clamp(-50.0, 150.0), ..ev }
//!     }
//! }
//! ```
//!
//! ## Function shapes
//!
//! **Shape 1: `fn(ev: InType) -> OutType`**
//! Bench-ctx is passed through the ABI automatically. Use when your stage only transforms
//! the domain event.
//!
//! **Shape 2: `fn(ev: InType, bench: BenchCtx) -> (OutType, BenchCtx)`**
//! Read access to the host-supplied benchmark context. The runtime ignores the
//! returned context and preserves its own sequence, timestamps, and hop history.
//!
//! **Legacy shape: `fn(ev) -> Event`**
//! For stages using the all-optional Event record (Path A compatibility).
//! No explicit type annotation needed — `Event` is assumed.
//!
//! A stage call produces exactly one output record. Filtering, batching,
//! persistent logical state, and external effects are not SDK capabilities in
//! this contract. A Wasm instance may still retain globals or memory between
//! calls, so automatic fusion/split eligibility must be declared explicitly;
//! the absence of a state API is not proof that a component is pure.

/// Declare a stage. Expands into the full wit-bindgen + Guest + export
/// scaffolding. The user writes only the transformation body.
#[macro_export]
macro_rules! stage {
    // ── Shape 1a: fn(ev: InType) -> OutType (typed, bench auto-forward) ──
    (
        fn $name:ident ( $ev:ident : $in_ty:ident ) -> $out_ty:ident $body:block
    ) => {
        $crate::__stage_common!();

        fn $name($ev: $in_ty) -> $out_ty $body

        struct __EpicoStage;

        impl Guest for __EpicoStage {
            fn process_event(
                ev: $in_ty,
                bench: BenchCtx,
            ) -> ($out_ty, BenchCtx) {
                ($name(ev), bench)
            }
        }

        export!(__EpicoStage);
    };

    // ── Shape 2: fn(ev: InType, bench: BenchCtx) -> (OutType, BenchCtx) ──
    (
        fn $name:ident ( $ev:ident : $in_ty:ident, $bench:ident : BenchCtx ) -> ( $out_ty:ident, BenchCtx ) $body:block
    ) => {
        $crate::__stage_common!();

        fn $name($ev: $in_ty, $bench: BenchCtx) -> ($out_ty, BenchCtx) $body

        struct __EpicoStage;

        impl Guest for __EpicoStage {
            fn process_event(
                ev: $in_ty,
                bench: BenchCtx,
            ) -> ($out_ty, BenchCtx) {
                $name(ev, bench)
            }
        }

        export!(__EpicoStage);
    };

    // ── Legacy shape 1b: fn(ev) -> Event (untyped, Path A compat) ──
    (
        fn $name:ident ( $ev:ident ) -> Event $body:block
    ) => {
        $crate::__stage_common!();

        fn $name($ev: Event) -> Event $body

        struct __EpicoStage;

        impl Guest for __EpicoStage {
            fn process_event(
                ev: Event,
                bench: BenchCtx,
            ) -> (Event, BenchCtx) {
                ($name(ev), bench)
            }
        }

        export!(__EpicoStage);
    };

    // ── Legacy shape 2b: fn(ev, bench) -> (Event, BenchCtx) ──
    (
        fn $name:ident ( $ev:ident, $bench:ident ) -> (Event, BenchCtx) $body:block
    ) => {
        $crate::__stage_common!();

        fn $name($ev: Event, $bench: BenchCtx) -> (Event, BenchCtx) $body

        struct __EpicoStage;

        impl Guest for __EpicoStage {
            fn process_event(
                ev: Event,
                bench: BenchCtx,
            ) -> (Event, BenchCtx) {
                $name(ev, bench)
            }
        }

        export!(__EpicoStage);
    };

    ($($invalid:tt)*) => {
        compile_error!(concat!(
            "unsupported epico stage signature; expected one of: ",
            "fn name(ev: Input) -> Output, ",
            "fn name(ev: Input, bench: BenchCtx) -> (Output, BenchCtx), ",
            "fn name(ev) -> Event, or ",
            "fn name(ev, bench) -> (Event, BenchCtx)"
        ));
    };
}

/// Declare a keyed stateful stage backed by Epico's host-owned `StateManager`.
///
/// The host looks up the key's state bytes before invoking the component and
/// commits the returned bytes atomically after the call succeeds.
///
/// Supported signatures:
/// - `fn name(ev: InType, state: Option<Vec<u8>>) -> (OutType, Option<Vec<u8>>)`
/// - `fn name(ev: InType, bench: BenchCtx, state: Option<Vec<u8>>) -> (OutType, BenchCtx, Option<Vec<u8>>)`
#[macro_export]
macro_rules! stateful_stage {
    (
        fn $name:ident (
            $ev:ident : $in_ty:ident,
            $state:ident : Option<Vec<u8>>
        ) -> ( $out_ty:ident, Option<Vec<u8>> ) $body:block
    ) => {
        $crate::__stage_common!();

        fn $name($ev: $in_ty, $state: Option<Vec<u8>>) -> ($out_ty, Option<Vec<u8>>) $body

        struct __EpicoStatefulStage;

        impl Guest for __EpicoStatefulStage {
            fn process_stateful(
                ev: $in_ty,
                bench: BenchCtx,
                state: Option<Vec<u8>>,
            ) -> ($out_ty, BenchCtx, Option<Vec<u8>>) {
                let (out, next_state) = $name(ev, state);
                (out, bench, next_state)
            }
        }

        export!(__EpicoStatefulStage);
    };

    (
        fn $name:ident (
            $ev:ident : $in_ty:ident,
            $bench:ident : BenchCtx,
            $state:ident : Option<Vec<u8>>
        ) -> ( $out_ty:ident, BenchCtx, Option<Vec<u8>> ) $body:block
    ) => {
        $crate::__stage_common!();

        fn $name(
            $ev: $in_ty,
            $bench: BenchCtx,
            $state: Option<Vec<u8>>,
        ) -> ($out_ty, BenchCtx, Option<Vec<u8>>) $body

        struct __EpicoStatefulStage;

        impl Guest for __EpicoStatefulStage {
            fn process_stateful(
                ev: $in_ty,
                bench: BenchCtx,
                state: Option<Vec<u8>>,
            ) -> ($out_ty, BenchCtx, Option<Vec<u8>>) {
                $name(ev, bench, state)
            }
        }

        export!(__EpicoStatefulStage);
    };

    ($($invalid:tt)*) => {
        compile_error!(concat!(
            "unsupported epico stateful_stage! signature; expected: ",
            "fn name(ev: Input, state: Option<Vec<u8>>) -> (Output, Option<Vec<u8>>) or ",
            "fn name(ev: Input, bench: BenchCtx, state: Option<Vec<u8>>) -> (Output, BenchCtx, Option<Vec<u8>>)"
        ));
    };
}

/// Internal helper: calls wit-bindgen and hoists types into scope.
///
/// Uses wildcard imports from both the exports and types namespaces so
/// that whatever record names the per-stage WIT declares (Reading,
/// Enriched, Event, etc.) are visible without qualification.
#[doc(hidden)]
#[macro_export]
macro_rules! __stage_common {
    () => {
        wit_bindgen::generate!({
            path: "wit",
        });

        // Import all types from the exported process interface. This
        // includes Guest (the trait), plus all record types that appear
        // in process-event's signature (Reading, Enriched, BenchCtx, etc).
        //
        // We do NOT also glob-import from epico::pipeline::types::*
        // because wit-bindgen re-exports the same types under both paths,
        // and two glob imports of the same name cause E0659 (ambiguous).
        // The exports::* path is sufficient for everything the user needs.
        #[allow(unused_imports)]
        use exports::epico::pipeline::process::*;
    };
}
