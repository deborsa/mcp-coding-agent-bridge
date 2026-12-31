use std::{io, path::Path};
use tokio::net::{UnixListener, UnixStream};
pub const ADMIN: &str = "/run/agent-bridge-admin/admin.sock";
const BRIDGE: &str = "/run/agent-bridge-broker/bridge.sock";
fn order(names: &str) -> io::Result<(usize, usize)> {
    match names {
        "bridge:admin" => Ok((0, 1)),
        "admin:bridge" => Ok((1, 0)),
        _ => Err(io::ErrorKind::InvalidInput.into()),
    }
}
pub fn listeners() -> io::Result<(UnixListener, UnixListener)> {
    let env = |k| std::env::var(k).map_err(|_| io::ErrorKind::InvalidInput);
    if env("LISTEN_PID")? != std::process::id().to_string() || env("LISTEN_FDS")? != "2" {
        return Err(io::ErrorKind::InvalidInput.into());
    }
    let (a, b) = order(&env("LISTEN_FDNAMES")?)?;
    let mut fds = listenfd::ListenFd::from_env();
    let mut take = |i, path: &str| -> io::Result<_> {
        let l = fds.take_unix_listener(i)?.ok_or(io::ErrorKind::NotFound)?;
        if l.local_addr()?.as_pathname() != Some(Path::new(path)) {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        l.set_nonblocking(true)?;
        UnixListener::from_std(l)
    };
    Ok((take(a, BRIDGE)?, take(b, ADMIN)?))
}
async fn rpc(args: &[String]) -> io::Result<serde_json::Value> {
    let mut s = UnixStream::connect(ADMIN).await?;
    if s.peer_cred()?.uid() != 0 {
        return Err(io::ErrorKind::PermissionDenied.into());
    }
    crate::ipc::write_frame(&mut s, &args).await?;
    crate::ipc::read_frame(&mut s).await
}
pub async fn cli(args: &[String]) -> io::Result<()> {
    if let [a, b, id] = args
        && a == "approvals"
        && b == "approve"
    {
        let info = rpc(&[a.clone(), "show".into(), id.clone()]).await?;
        println!("{}", serde_json::to_string_pretty(&info)?);
        if info.get("error").is_some() {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        eprintln!("Allow full access to this thread until revoked? [yes/No]");
        let mut line = String::new();
        std::io::stdin().read_line(&mut line)?;
        if line.trim() != "yes" {
            return Err(io::ErrorKind::PermissionDenied.into());
        }
    }
    let v = rpc(args).await?;
    println!("{}", serde_json::to_string_pretty(&v)?);
    if v.get("error").is_some() {
        return Err(io::ErrorKind::InvalidInput.into());
    }
    Ok(())
}
#[test]
fn named_fds() {
    assert_eq!(order("admin:bridge").unwrap(), (1, 0));
    assert_eq!(order("bridge:admin").unwrap(), (0, 1));
    for n in ["admin:admin", "bridge", "admin:other", ""] {
        assert!(order(n).is_err())
    }
}
