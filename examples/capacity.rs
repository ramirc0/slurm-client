//! Prints the free cores, memory and GPUs of each partition.

use std::collections::HashMap;
use std::error::Error;

use slurm_client::{Client, Config, Gres, GresError, Node, NodeBaseState, NodeStateFlags};

#[derive(Default)]
struct Free {
    nodes: u32,
    cores: u32,
    mebibytes: u64,
    gpus: u64,
}

fn takes_work(node: &Node) -> bool {
    let out_of_service = NodeStateFlags::DRAIN
        | NodeStateFlags::FAIL
        | NodeStateFlags::NOT_RESPONDING
        | NodeStateFlags::POWERED_DOWN
        | NodeStateFlags::POWERING_DOWN
        | NodeStateFlags::MAINTENANCE;
    let up = matches!(
        node.state.base,
        NodeBaseState::Idle | NodeBaseState::Mixed | NodeBaseState::Allocated
    );
    up && !node.state.flags.intersects(out_of_service)
}

fn gpus(list: Option<&Gres>) -> Result<u64, GresError> {
    let Some(list) = list else { return Ok(0) };
    let entries = list.entries()?;
    Ok(entries
        .iter()
        .filter(|entry| entry.name == "gpu")
        .map(|entry| entry.count)
        .sum())
}

fn free_on(node: &Node) -> Result<Free, GresError> {
    Ok(Free {
        nodes: 1,
        cores: u32::from(node.cpus.saturating_sub(node.alloc_cpus)),
        mebibytes: node.real_memory.saturating_sub(node.alloc_memory),
        gpus: gpus(node.gres.as_ref())?.saturating_sub(gpus(node.gres_used.as_ref())?),
    })
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn Error>> {
    let slurm = Client::connect(Config::discover()?).await?;
    let nodes = slurm.nodes().await?.records;
    let by_name: HashMap<&str, &Node> = nodes
        .iter()
        .map(|node| (node.name.as_str(), node))
        .collect();

    println!(
        "{:<12} {:<8} {:>11} {:>13} {:>9} {:>5}",
        "PARTITION", "STATE", "NODES", "CORES", "MEMORY", "GPUS"
    );
    for partition in slurm.partitions().await?.records {
        let mut free = Free::default();
        for name in partition.nodes.expand()? {
            let Some(node) = by_name.get(name.as_str()) else {
                continue;
            };
            if takes_work(node) {
                let here = free_on(node)?;
                free.nodes += here.nodes;
                free.cores += here.cores;
                free.mebibytes += here.mebibytes;
                free.gpus += here.gpus;
            }
        }
        println!(
            "{:<12} {:<8} {:>11} {:>13} {:>7} G {:>5}",
            partition.name,
            format!("{:?}", partition.state),
            format!("{}/{}", free.nodes, partition.total_nodes),
            format!("{}/{}", free.cores, partition.total_cpus),
            free.mebibytes / 1024,
            free.gpus,
        );
    }
    Ok(())
}
