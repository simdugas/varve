use std::path::PathBuf;

use varve_proto::protocol::{Endpoint, MetadataResponse};

use crate::conn::Address;
use crate::error::Error;
use crate::util::TopicMap;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Transport {
    Tcp,
    Uds,
}

impl Transport {
    pub(crate) fn of(a: &Address) -> Transport {
        match a {
            Address::Tcp(_) => Transport::Tcp,
            Address::Uds(_) => Transport::Uds,
        }
    }
}

/// A core's endpoints as the server reports them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CoreInfo {
    pub core: u16,
    /// TCP address, e.g. `127.0.0.1:9100`.
    pub tcp: String,
    /// Unix socket path; empty if the server has none.
    pub uds: String,
}

#[derive(Debug, Default)]
pub(crate) struct Routing {
    pub(crate) cores: Vec<CoreInfo>,
    pub(crate) topics: TopicMap<u16>,
}

impl Routing {
    pub(crate) fn update(&mut self, m: &MetadataResponse<'_>) {
        self.cores = m.cores.iter().map(info).collect();
        self.topics = m
            .topics
            .iter()
            .filter_map(|t| t.core.ok().map(|c| (t.name.to_string(), c)))
            .collect();
    }

    pub(crate) fn redirect(&mut self, topic: &str, owner: &Endpoint<'_>) {
        let i = owner.core as usize;
        if self.cores.len() <= i {
            self.cores.resize_with(i + 1, || CoreInfo {
                core: 0,
                tcp: String::new(),
                uds: String::new(),
            });
        }
        self.cores[i] = info(owner);
        self.topics.insert(topic.to_string(), owner.core);
    }

    pub(crate) fn owner(&self, topic: &str) -> Option<u16> {
        self.topics.get(topic).copied()
    }

    pub(crate) fn address(&self, core: u16, transport: Transport) -> Result<Address, Error> {
        let no = Error::NoEndpoint { core };
        let info = self.cores.get(core as usize).ok_or(no.clone())?;
        match transport {
            Transport::Tcp => info.tcp.parse().map(Address::Tcp).map_err(|_| no),
            Transport::Uds if info.uds.is_empty() => Err(no),
            Transport::Uds => Ok(Address::Uds(PathBuf::from(&info.uds))),
        }
    }

    pub(crate) fn core_at(&self, a: &Address) -> Option<u16> {
        let t = Transport::of(a);
        (0..self.cores.len() as u16).find(|&c| matches!(self.address(c, t), Ok(x) if x == *a))
    }
}

fn info(e: &Endpoint<'_>) -> CoreInfo {
    CoreInfo {
        core: e.core,
        tcp: e.tcp.to_string(),
        uds: e.uds.to_string(),
    }
}
