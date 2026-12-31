use mcp_coding_agent_bridge::codex::Session;
use serde_json::json;
use std::{env, path::Path};

#[tokio::main(flavor = "current_thread")]
async fn main() -> std::process::ExitCode {
    let args: Vec<_> = env::args().skip(1).collect();
    let diagnostic = match args.as_slice() {
        [a, b, p] if a == "config" && b == "validate" => Some((p, false)),
        [a, p] if a == "doctor" => Some((p, true)),
        _ => None,
    };
    if let Some((path, doctor)) = diagnostic {
        return match mcp_coding_agent_bridge::service::diagnose(path, doctor) {
            Ok(()) => std::process::ExitCode::SUCCESS,
            Err(error) => {
                eprintln!("{error}");
                std::process::ExitCode::FAILURE
            }
        };
    }
    if args.first().is_some_and(|a| a == "admin") {
        return match mcp_coding_agent_bridge::admin::cli(&args[1..]).await {
            Ok(()) => std::process::ExitCode::SUCCESS,
            Err(e) => {
                eprintln!("{e}");
                std::process::ExitCode::FAILURE
            }
        };
    }
    // Started by systemd around a Claude or Antigravity turn, not meant for users.
    if let [command, base, id] = args.as_slice()
        && matches!(command.as_str(), "claude-begin" | "claude-finish")
    {
        return match mcp_coding_agent_bridge::claude::control::helper(command, Path::new(base), id)
        {
            Ok(()) => std::process::ExitCode::SUCCESS,
            Err(_) => std::process::ExitCode::FAILURE,
        };
    }
    if args
        .first()
        .is_some_and(|command| matches!(command.as_str(), "agy-launch" | "agy-inspect"))
    {
        return match mcp_coding_agent_bridge::antigravity::launch::main(&args) {
            Ok(()) => std::process::ExitCode::SUCCESS,
            Err(error) => {
                eprintln!("{error}");
                std::process::ExitCode::FAILURE
            }
        };
    }
    if args.first().is_some_and(|arg| arg == "broker") && (2..=3).contains(&args.len()) {
        return match mcp_coding_agent_bridge::service::run(
            args[1].clone().into(),
            args.get(2).map(Into::into),
        )
        .await
        {
            Ok(()) => std::process::ExitCode::SUCCESS,
            Err(error) => {
                eprintln!("Broker stopped: {error}");
                std::process::ExitCode::FAILURE
            }
        };
    }
    if let [command, socket, uid] = args.as_slice()
        && command == "mcp"
    {
        let Ok(uid) = uid.parse() else {
            eprintln!("Invalid listener UID");
            return std::process::ExitCode::FAILURE;
        };
        if mcp_coding_agent_bridge::gateway::serve(socket.into(), uid)
            .await
            .is_err()
        {
            eprintln!("MCP session failed");
            return std::process::ExitCode::FAILURE;
        }
        return std::process::ExitCode::SUCCESS;
    }
    if let [
        command,
        directory,
        executable,
        uid,
        database,
        thread,
        test_id,
    ] = args.as_slice()
        && matches!(command.as_str(), "live-check" | "recover-check")
    {
        let Ok(uid) = uid.parse() else {
            eprintln!("Invalid Codex UID");
            return std::process::ExitCode::FAILURE;
        };
        let result = if command == "recover-check" {
            mcp_coding_agent_bridge::live_check::recover(
                Path::new(directory),
                Path::new(executable),
                uid,
                database.into(),
                thread,
                test_id,
            )
            .await
        } else {
            mcp_coding_agent_bridge::live_check::run(
                Path::new(directory),
                Path::new(executable),
                uid,
                database.into(),
                thread,
                test_id,
            )
            .await
        };
        return match result {
            Ok(()) => {
                println!(
                    "Verified queue acceptance, exact turn correlation, and final test response"
                );
                std::process::ExitCode::SUCCESS
            }
            Err(error) => {
                eprintln!("Live check stopped: {error:?}");
                std::process::ExitCode::FAILURE
            }
        };
    }
    if let [command, directory, executable, uid, thread] = args.as_slice()
        && command == "check-target"
    {
        let Ok(uid) = uid.parse() else {
            eprintln!("Invalid Codex UID");
            return std::process::ExitCode::FAILURE;
        };
        if !mcp_coding_agent_bridge::live_check::uuid_shape(thread) {
            eprintln!("Invalid test thread UUID");
            return std::process::ExitCode::FAILURE;
        }
        let result = async {
            let session =
                Session::connect(Path::new(directory), Path::new(executable), uid).await?;
            session.client.check_test_target(thread).await
        }
        .await;
        return match result {
            Ok(()) => {
                println!("Test thread is loaded and idle, with an empty native queue");
                std::process::ExitCode::SUCCESS
            }
            Err(error) => {
                eprintln!("Target check stopped: {error:?}");
                std::process::ExitCode::FAILURE
            }
        };
    }
    let [command, directory, executable, uid] = args.as_slice() else {
        eprintln!("Usage: agent-bridge config validate FILE | doctor FILE | broker FILE");
        eprintln!("       agent-bridge admin {{approvals|grants|requests}} SUBCOMMAND [ARGS...]");
        eprintln!("       agent-bridge probe SOCKET_DIRECTORY CODEX_BINARY CODEX_UID");
        eprintln!(
            "       agent-bridge check-target SOCKET_DIRECTORY CODEX_BINARY CODEX_UID THREAD_UUID"
        );
        eprintln!(
            "       agent-bridge {{live-check|recover-check}} SOCKET_DIRECTORY CODEX_BINARY CODEX_UID DB_PATH THREAD_UUID CHECK_UUID"
        );
        eprintln!("       agent-bridge mcp BROKER_SOCKET LISTENER_UID");
        return std::process::ExitCode::FAILURE;
    };
    let Ok(uid) = uid.parse() else {
        eprintln!("Invalid Codex UID");
        return std::process::ExitCode::FAILURE;
    };
    if command != "probe" {
        eprintln!("Unknown command");
        return std::process::ExitCode::FAILURE;
    }
    match probe(Path::new(directory), Path::new(executable), uid).await {
        Ok(()) => std::process::ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("Codex probe failed: {error:?}");
            std::process::ExitCode::FAILURE
        }
    }
}

async fn probe(
    directory: &Path,
    executable: &Path,
    uid: u32,
) -> Result<(), mcp_coding_agent_bridge::codex::Error> {
    let session = Session::connect(directory, executable, uid).await?;
    let user_agent = &session.user_agent;
    let loaded = session.client.call("thread/loaded/list", json!({})).await?;
    let count = loaded["data"].as_array().map_or(0, Vec::len);
    if let Some(id) = loaded["data"]
        .as_array()
        .and_then(|entries| entries.first())
        .and_then(|id| id.as_str())
    {
        session
            .client
            .call("thread/queue/list", json!({"threadId": id, "limit": 1}))
            .await?;
        println!("{user_agent}: loaded threads {count}, read-only queue RPC verified");
    } else {
        println!("{user_agent}: loaded threads {count}");
    }
    Ok(())
}
