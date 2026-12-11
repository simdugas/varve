#[cfg(feature = "count-allocs")]
#[global_allocator]
static ALLOC: varve_server::alloc_count::Counting = varve_server::alloc_count::Counting;

fn main() -> std::process::ExitCode {
    #[cfg(feature = "count-allocs")]
    varve_server::alloc_count::report();
    varve_server::cli::main()
}
