//! `REQUEST_NODE_INFO` and its reply.

use super::{SHOW_ALL, SHOW_DETAIL};
use crate::error::DecodeError;
use crate::gres::Gres;
use crate::listing::{Listing, instant};
use crate::node::{Energy, ExternalSensors, Node, NodeBaseState, NodeState, NodeStateFlags};
use crate::pack::{NO_VAL, Pack, Unpack};
use crate::protocol::Protocol;
use crate::tres::Tres;
use crate::user::Uid;

const NODE_STATE_BASE: u32 = 0xf;

/// The select plugins whose node data this crate decodes. Both pack the same fields.
const SELECT_LINEAR: u32 = 102;
const SELECT_CONS_TRES: u32 = 109;

/// A request for every node, with the resources in use, whatever their last update.
pub(crate) fn request(_protocol: Protocol) -> Vec<u8> {
    let mut body = Pack::default();
    body.time(0).u16(SHOW_ALL | SHOW_DETAIL);
    body.into_bytes()
}

/// Decodes a `RESPONSE_NODE_INFO` body.
pub(crate) fn decode(body: &[u8], protocol: Protocol) -> Result<Listing<Node>, DecodeError> {
    let u = &mut Unpack::new(body);
    let record_count = u.u32()?;
    let last_update = u.time()?;
    // Since 25.11 the controller sends no record for a node the caller may not see.
    let hidden_nodes = if protocol >= Protocol::V25_11 {
        u.bitmap()?.unwrap_or_default()
    } else {
        Vec::new()
    };
    let hidden = u32::try_from(hidden_nodes.len()).unwrap_or(u32::MAX);
    let records = u.records(record_count.saturating_sub(hidden), |u| node(u, protocol))?;
    u.finish()?;
    Ok(Listing {
        updated: instant(last_update),
        records,
    })
}

fn state(node_state: u32) -> NodeState {
    NodeState {
        base: match node_state & NODE_STATE_BASE {
            0 => NodeBaseState::Unknown,
            1 => NodeBaseState::Down,
            2 => NodeBaseState::Idle,
            3 => NodeBaseState::Allocated,
            4 => NodeBaseState::Error,
            5 => NodeBaseState::Mixed,
            6 => NodeBaseState::Future,
            other => NodeBaseState::Other(other),
        },
        flags: NodeStateFlags::from_bits_retain(node_state & !NODE_STATE_BASE),
    }
}

/// `_unpack_node_info_members`.
fn node(u: &mut Unpack, protocol: Protocol) -> Result<Node, DecodeError> {
    let name = u.str()?.unwrap_or_default();
    let node_hostname = u.str()?;
    let node_addr = u.str()?;
    let bcast_address = u.str()?;
    let cert_flags = if protocol >= Protocol::V25_11 {
        u.u16()?
    } else {
        0
    };
    let port = u.u16()?;
    let next_state = u.u32()?;
    let node_state = u.u32()?;
    let version = u.str()?;
    let cpus = u.u16()?;
    let boards = u.u16()?;
    let sockets = u.u16()?;
    let cores = u.u16()?;
    let threads = u.u16()?;
    let real_memory = u.u64()?;
    let tmp_disk = u.u32()?;
    let gpu_spec = if protocol >= Protocol::V25_11 {
        u.str()?
    } else {
        None
    };
    let mcs_label = u.str()?;
    let owner = u.opt_u32()?;
    let core_spec_cnt = u.u16()?;
    let cpu_bind = u.u32()?;
    let mem_spec_limit = u.u64()?;
    let cpu_spec_list = u.str()?;
    let cpus_efctv = u.u16()?;
    let cpu_load = u.opt_u32()?;
    let free_mem = u.opt_u64()?;
    let weight = u.u32()?;
    let res_cores_per_gpu = if protocol >= Protocol::V25_11 {
        u.u16()?
    } else {
        0
    };
    let reason_uid = u.opt_u32()?;
    let boot_time = u.opt_time()?;
    let last_busy = u.opt_time()?;
    let reason_time = u.opt_time()?;
    let resume_after = u.opt_time()?;
    let slurmd_start_time = u.opt_time()?;
    let cert_last_renewal = if protocol >= Protocol::V25_11 {
        u.opt_time()?
    } else {
        None
    };

    // Until 25.11 these come through `select_g_select_nodeinfo_unpack`, behind the plugin's ID.
    if protocol < Protocol::V25_11 {
        let offset = u.offset();
        let plugin_id = u.u32()?;
        if !matches!(plugin_id, SELECT_LINEAR | SELECT_CONS_TRES) {
            return Err(DecodeError::Unsupported {
                offset,
                what: "select plugin",
            });
        }
    }
    let alloc_cpus = u.u16()?;
    let alloc_memory = u.u64()?;
    let tres_alloc_fmt_str = u.str()?;
    let tres_alloc_weighted = if protocol >= Protocol::V25_11 {
        0.0
    } else {
        u.double()?
    };

    let arch = u.str()?;
    let features = u.csv()?;
    let features_act = u.csv()?;
    let gres = u.str()?;
    let gres_drain = u.str()?;
    let gres_used = u.str()?;
    let os = u.str()?;
    let comment = u.str()?;
    let extra = u.str()?;
    let instance_id = u.str()?;
    let instance_type = u.str()?;
    let parameters = if protocol >= Protocol::V25_11 {
        u.str()?
    } else {
        None
    };
    let reason = u.str()?;

    // acct_gather_energy_unpack
    let energy = Energy {
        base_consumed_energy: u.u64()?,
        average_watts: u.u32()?,
        consumed_energy: u.opt_u64()?,
        current_watts: u.opt_u32()?,
        previous_consumed_energy: u.u64()?,
        poll_time: u.opt_time()?,
        slurmd_start_time: if protocol >= Protocol::V25_11 {
            u.opt_time()?
        } else {
            None
        },
    };
    // 25.11 dropped `ext_sensors_data_unpack` and `power_mgmt_data_unpack`.
    let (external_sensors, cap_watts) = if protocol >= Protocol::V25_11 {
        (ExternalSensors::default(), None)
    } else {
        let external_sensors = ExternalSensors {
            consumed_energy: u.opt_u64()?,
            temperature: u.opt_u32()?,
            energy_update_time: u.opt_time()?,
            current_watts: u.opt_u32()?,
        };
        (external_sensors, u.opt_u32()?)
    };

    let tres_fmt_str = u.str()?;
    let resv_name = u.str()?;
    let topology_str = if protocol >= Protocol::V25_11 {
        u.str()?
    } else {
        None
    };

    // The controller reports a partly allocated node as allocated or idle. libslurm's
    // `_set_node_mixed_op` turns it into mixed for scontrol and sinfo, and so does this.
    let idle_cpus = cpus_efctv.saturating_sub(alloc_cpus);
    let partly_allocated = (idle_cpus != 0 && idle_cpus < cpus_efctv)
        || (tres_alloc_fmt_str.is_some() && idle_cpus == cpus_efctv);
    let mut state = state(node_state);
    if partly_allocated {
        state.base = NodeBaseState::Mixed;
    }

    Ok(Node {
        name,
        hostname: node_hostname,
        address: node_addr,
        broadcast_address: bcast_address,
        port,
        next_state: (next_state != NO_VAL).then(|| self::state(next_state)),
        state,
        version,
        cpus,
        boards,
        sockets,
        cores_per_socket: cores,
        threads_per_core: threads,
        real_memory,
        tmp_disk,
        mcs_label,
        owner: owner.map(Uid),
        specialized_cores: core_spec_cnt,
        cpu_bind,
        specialized_memory: mem_spec_limit,
        specialized_cpus: cpu_spec_list,
        effective_cpus: cpus_efctv,
        cpu_load: cpu_load.map(|hundredths| f64::from(hundredths) / 100.0),
        free_memory: free_mem,
        weight,
        reason_uid: reason_uid.map(Uid),
        boot_time,
        last_busy,
        reason_time,
        resume_after,
        slurmd_start_time,
        alloc_cpus,
        alloc_memory,
        alloc_tres: tres_alloc_fmt_str.map(Tres::from),
        alloc_tres_weighted: tres_alloc_weighted,
        architecture: arch,
        features,
        active_features: features_act,
        gres: gres.map(Gres::from),
        gres_drain: gres_drain.map(Gres::from),
        gres_used: gres_used.map(Gres::from),
        operating_system: os,
        comment,
        extra,
        instance_id,
        instance_type,
        reason,
        energy,
        external_sensors,
        power_cap: cap_watts,
        tres: tres_fmt_str.map(Tres::from),
        reservation: resv_name,
        certificate_flags: cert_flags,
        certificate_renewed: cert_last_renewal,
        gpu_cores: gpu_spec,
        reserved_cores_per_gpu: res_cores_per_gpu,
        parameters,
        topology: topology_str,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    const FIXTURE: &[u8] = include_bytes!("../../tests/fixtures/23.11/nodes.bin");
    const FIXTURE_25_11: &[u8] = include_bytes!("../../tests/fixtures/25.11/nodes.bin");

    #[test]
    fn decodes_the_private_clusters_node() {
        insta::assert_debug_snapshot!(decode(FIXTURE, Protocol::V23_11).unwrap());
        insta::assert_debug_snapshot!(
            "nodes_25_11",
            decode(FIXTURE_25_11, Protocol::V25_11).unwrap()
        );
    }

    #[test]
    fn a_cut_reply_fails_without_panicking() {
        for (fixture, protocol) in [
            (FIXTURE, Protocol::V23_11),
            (FIXTURE_25_11, Protocol::V25_11),
        ] {
            for len in 0..fixture.len() {
                assert!(decode(&fixture[..len], protocol).is_err(), "{len}");
            }
        }
    }

    #[test]
    fn another_select_plugins_node_data_is_refused() {
        let mut body = FIXTURE.to_vec();
        let plugin = body
            .windows(4)
            .position(|bytes| bytes == SELECT_CONS_TRES.to_be_bytes())
            .unwrap();
        body[plugin + 3] = 107;
        assert!(matches!(
            decode(&body, Protocol::V23_11),
            Err(DecodeError::Unsupported { .. })
        ));
    }
}
