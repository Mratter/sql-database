use engine::simulation::{Workload, run};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    let [seed, nodes, count, mode] = args.as_slice() else {
        return Err("usage: sim SEED NODES OPERATIONS register|orders|transactions".into());
    };
    let workload = match mode.as_str() {
        "register" => Workload::Register,
        "transactions" => Workload::Transactions,
        "orders" => Workload::Orders,
        _ => return Err("unknown workload".into()),
    };
    println!(
        "{}",
        serde_json::to_string(&run(
            seed.parse()?,
            nodes.parse()?,
            workload,
            count.parse()?
        ))?
    );
    Ok(())
}
