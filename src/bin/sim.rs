use engine::simulation::run;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    let [seed, nodes, count, mode] = args.as_slice() else {
        return Err("usage: sim SEED NODES OPERATIONS register|orders".into());
    };
    if !matches!(mode.as_str(), "register" | "orders") {
        return Err("unknown workload".into());
    }
    println!(
        "{}",
        serde_json::to_string(&run(
            seed.parse()?,
            nodes.parse()?,
            mode == "orders",
            count.parse()?
        ))?
    );
    Ok(())
}
