//! Minimal route setup for the TUN interface.
//!
//! Production code should replace `netsh` / `ip` with lanfabric's
//! `node-core/src/win_net.rs` and `nl_route.rs`.

use anyhow::Result;
#[cfg(any(windows, target_os = "linux"))]
use anyhow::{Context, bail};
use std::net::Ipv4Addr;
#[cfg(any(windows, target_os = "linux"))]
use std::process::Command;

#[cfg(windows)]
use std::os::windows::process::CommandExt;
#[cfg(windows)]
use std::time::Duration;

#[cfg(windows)]
fn netsh(args: &[&str]) -> Result<()> {
    const CREATE_NO_WINDOW: u32 = 0x0800_0000;
    let output = Command::new(r"C:\Windows\System32\netsh.exe")
        .args(args)
        .creation_flags(CREATE_NO_WINDOW)
        .output()
        .with_context(|| format!("spawn netsh {args:?}"))?;
    if !output.status.success() {
        bail!(
            "netsh {args:?} failed\nstdout: {}\nstderr: {}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
    }
    Ok(())
}

/// VpnService installs the room route while building the interface.
#[cfg(target_os = "android")]
pub fn configure_route(_iface: &str, net: Ipv4Addr, len: u8) -> Result<()> {
    tracing::debug!(%net, len, "Android VpnService owns the room route");
    Ok(())
}

/// Add `net/len` as an on-link route through `iface`.
#[cfg(windows)]
pub fn configure_route(iface: &str, net: Ipv4Addr, len: u8) -> Result<()> {
    let prefix = format!("{net}/{len}");
    let mut last = None;
    for attempt in 1..=12 {
        let result = (|| -> Result<()> {
            let _ = netsh(&["interface", "set", "interface", iface, "admin=enable"]);
            let _ = netsh(&[
                "interface",
                "ipv4",
                "delete",
                "route",
                &prefix,
                &format!("interface={iface}"),
            ]);
            netsh(&[
                "interface",
                "ipv4",
                "add",
                "route",
                &prefix,
                &format!("interface={iface}"),
                "metric=1",
                "store=active",
            ])
        })();
        match result {
            Ok(()) => {
                tracing::info!(iface, %net, len, attempt, "room subnet route installed");
                return Ok(());
            }
            Err(err) => {
                last = Some(err);
                std::thread::sleep(Duration::from_millis(500));
            }
        }
    }
    Err(last.expect("at least one attempt"))
}

#[cfg(target_os = "linux")]
fn ip(args: &[&str]) -> Result<()> {
    let output = Command::new("ip")
        .args(args)
        .output()
        .or_else(|_| Command::new("/usr/sbin/ip").args(args).output())
        .with_context(|| format!("spawn ip {args:?}"))?;
    if !output.status.success() {
        bail!(
            "ip {args:?} failed\nstdout: {}\nstderr: {}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
    }
    Ok(())
}

#[cfg(target_os = "linux")]
pub fn configure_route(iface: &str, net: Ipv4Addr, len: u8) -> Result<()> {
    let prefix = format!("{net}/{len}");
    ip(&["route", "replace", &prefix, "dev", iface])?;
    tracing::info!(iface, %net, len, "room subnet route installed");
    Ok(())
}

#[cfg(windows)]
pub fn remove_route(iface: &str, net: Ipv4Addr, len: u8) -> Result<()> {
    let prefix = format!("{net}/{len}");
    netsh(&[
        "interface",
        "ipv4",
        "delete",
        "route",
        &prefix,
        &format!("interface={iface}"),
    ])?;
    tracing::info!(iface, %net, len, "room subnet route removed");
    Ok(())
}

#[cfg(target_os = "linux")]
pub fn remove_route(iface: &str, net: Ipv4Addr, len: u8) -> Result<()> {
    let prefix = format!("{net}/{len}");
    ip(&["route", "delete", &prefix, "dev", iface])?;
    tracing::info!(iface, %net, len, "room subnet route removed");
    Ok(())
}

#[cfg(target_os = "android")]
pub fn remove_route(_iface: &str, _net: Ipv4Addr, _len: u8) -> Result<()> {
    Ok(())
}
