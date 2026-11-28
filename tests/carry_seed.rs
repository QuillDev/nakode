//! Seeds a scratch session store with the real old Engine, for the carry-old-sessions proof.
//!
//! This is not part of the ordinary suite. It runs only when `CARRY_ROOT` names a private
//! temporary directory, and refuses to start unless `HOME` and the store path lie inside it.
//! The proof script in the `FStack` checkout (`tools/carry-old-sessions/run-proof.sh`) sets
//! everything up and runs it:
//!
//! ```sh
//! cargo test --features e2e-fixture-provider --test carry_seed -- --ignored --nocapture
//! ```
//!
//! It starts the old `nakode` service, drives it through the public SDK against the deterministic
//! fixture provider, stops the service with turns still running, and writes
//! `$CARRY_ROOT/old-manifest.json` describing what it created.

#![cfg(all(unix, feature = "e2e-fixture-provider"))]

use std::{
    error::Error,
    fs,
    path::{Path, PathBuf},
    process::{Command, Stdio},
    time::{Duration, Instant},
};

use nakode::session::SqliteSessionRepository;
use nakode_sdk::{NakodeClient, v1 as api};
use serde_json::{Value, json};

type TestResult<T = ()> = Result<T, Box<dyn Error>>;

const PROFILE: &str = "carry-proof-profile";
const MACHINE_KEY: &str = "00c0ffee00c0ffee-direct";
const CLAUDE_MODEL: &str = "claude-agent/opus";
const TURN_LIMIT: Duration = Duration::from_secs(60);

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "run by tools/carry-old-sessions/run-proof.sh in the FStack checkout"]
async fn seed_old_store() -> TestResult {
    let root = PathBuf::from(std::env::var("CARRY_ROOT")?);
    let store = confirm_isolated(&root)?;

    // The old machine home, laid out the way the old desktop install laid it out.
    // The cutover rehearsal names the key its Hub gives the machine, and seeds a second home.
    let key = std::env::var("CARRY_MACHINE_KEY").unwrap_or_else(|_| MACHINE_KEY.to_owned());
    let machine_home = root.join("home/.fstack/desktop-hosts").join(&key);
    let chat_folder = machine_home.join("nakode/chats/carry-chat");
    // A ticket agent works at its stack's root; the repository checkout is inside it.
    let stack = machine_home.join("worktrees/carry-stack");
    let worktree = stack.join("repo");
    let other_folder = machine_home.join("nakode/chats/other");
    for directory in [&chat_folder, &worktree, &other_folder] {
        fs::create_dir_all(directory)?;
    }
    fs::write(worktree.join("README.md"), "carry proof worktree\n")?;

    let binary = root.join("bin").join(&key).join("nakode");
    fs::create_dir_all(binary.parent().ok_or("bin")?)?;
    fs::copy(env!("CARGO_BIN_EXE_nakode"), &binary)?;
    let socket = start_service(&binary, &root)?;
    let client = NakodeClient::connect_unix(&socket).await?;
    client
        .set_provider_credential(api::SetProviderCredentialRequest {
            mutation: None,
            provider_id: "openai-codex".to_owned(),
            kind: "api_key".to_owned(),
            credential: "carry-proof-fixture-only".to_owned(),
        })
        .await?;

    // The old Host asked for the workspace named by FSTACK_HOST_NAKODE_WORKSPACE, which the
    // desktop install left empty.
    let workspace = wait_for_workspace(&client).await?;
    eprintln!(
        "carry seed: workspace {} at {:?}",
        workspace.workspace_id, workspace.workspace_path
    );
    let workspace_id = workspace.workspace_id.clone();

    let seeded = seed_sessions(
        &client,
        &workspace_id,
        &chat_folder,
        &stack,
        &other_folder,
    )
    .await?;

    // 6. A Claude session with two completed turns, through the offline Claude stub. A second home
    // in a shared store skips it: the Claude sign-in it would add again belongs to the first.
    let seeded = if std::env::var("CARRY_SHARED_STORE").as_deref() == Ok("1") {
        seeded
    } else {
        let claude = seed_claude_session(&client, &workspace_id, &chat_folder).await?;
        [seeded, vec![("claude", claude)]].concat()
    };

    // 7. A Cursor session, if this Engine can make one without a Cursor sign-in.
    let cursor = create_cursor_session(&client, &workspace_id, &other_folder).await;

    let mut sessions = Vec::new();
    for (label, id) in &seeded {
        sessions.push(describe(&client, label, id).await?);
    }
    let cursor_record = match &cursor {
        Ok(id) => describe(&client, "cursor", id).await?,
        Err(error) => json!({"label": "cursor", "refused": error.to_string()}),
    };
    sessions.push(cursor_record);
    let listed = client.list_session_inventory(&workspace_id, 200).await?;
    let server = client.get_server_info().await?;

    // The cutover stops the old service while these turns are still running.
    stop_service(&binary, &root)?;

    let manifest = json!({
        "engine": "old",
        "store": store,
        "workspace": {"id": workspace.workspace_id, "path": workspace.workspace_path},
        "machine_home": machine_home,
        "server_id": server.server_id,
        "listed_session_ids": listed.sessions.iter().map(|summary| summary.id.clone()).collect::<Vec<_>>(),
        "sessions": sessions,
    });
    let manifest_path = if key == MACHINE_KEY {
        root.join("old-manifest.json")
    } else {
        root.join(format!("old-manifest-{key}.json"))
    };
    fs::write(&manifest_path, serde_json::to_string_pretty(&manifest)?)?;
    eprintln!("carry seed: wrote {}", manifest_path.display());
    Ok(())
}

/// Refuses to run unless every location the old Engine derives from `HOME` is inside `root`.
/// Creates the five sessions the proof carries, leaving the last three mid-turn, and returns
/// them by label.
async fn seed_sessions(
    client: &NakodeClient,
    workspace_id: &str,
    chat_folder: &Path,
    worktree: &Path,
    other_folder: &Path,
) -> TestResult<Vec<(&'static str, String)>> {
    // 1. A Chat with several completed turns, two of them with tool calls.
    let chat = create(
        client,
        workspace_id,
        "Carry Chat",
        api::OrchestratorKind::Chat,
        chat_folder,
        None,
    )
    .await?;
    prompt_and_wait(client, &chat, "First question, no tools").await?;
    prompt_and_wait(
        client,
        &chat,
        "Write a note [bash: printf 'carried note' > note.txt && echo wrote]",
    )
    .await?;
    prompt_and_wait(client, &chat, "Read it back [bash: cat note.txt]").await?;
    prompt_and_wait(client, &chat, "Thanks, last plain turn").await?;

    // 2. An agent session linked to the Chat as its parent, working in a stack worktree.
    let agent = create(
        client,
        workspace_id,
        "Carry Agent",
        api::OrchestratorKind::Agent,
        worktree,
        Some(&chat),
    )
    .await?;
    prompt_and_wait(client, &agent, "Agent task [bash: ls]").await?;

    // 3. A session whose turn is running when the Engine stops, with a follow-up queued behind it.
    let queued = create(
        client,
        workspace_id,
        "Carry Queued",
        api::OrchestratorKind::Chat,
        other_folder,
        None,
    )
    .await?;
    prompt_and_wait(client, &queued, "Completed turn before the held one").await?;
    send(client, &queued, "Long answer [hold]").await?;
    wait_until(client, &queued, "turn running", |state| {
        state.active_turn.is_some()
    })
    .await?;
    client
        .enqueue_prompt(
            &queued,
            prompt_input("Queued follow-up written before cutover"),
            None,
        )
        .await?;
    wait_until(client, &queued, "follow-up queued", |state| {
        !state.queue.is_empty()
    })
    .await?;

    // 4. A session interrupted while a local tool call is still running.
    let interrupted = create(
        client,
        workspace_id,
        "Carry Interrupted",
        api::OrchestratorKind::Agent,
        worktree,
        None,
    )
    .await?;
    prompt_and_wait(client, &interrupted, "Completed turn before the tool call").await?;
    send(client, &interrupted, "Run the slow step [bash: sleep 600]").await?;
    wait_until(client, &interrupted, "tool call running", |state| {
        state.active_turn.is_some()
            && state.transcript.as_ref().is_some_and(|page| {
                page.entries.iter().any(|entry| {
                    entry.kind == api::TranscriptEntryKind::Tool as i32
                        && entry.status == api::TranscriptEntryStatus::Running as i32
                })
            })
    })
    .await?;

    // 5. A session waiting on a hosted (external) tool result, like a ticket tool.
    let hosted = create_with_external_tool(client, workspace_id, chat_folder).await?;
    send(
        client,
        &hosted,
        "Add a ticket note [external: fstack_ticket_note]",
    )
    .await?;
    wait_until(client, &hosted, "hosted tool call pending", |state| {
        !state.external_tool_calls.is_empty()
    })
    .await?;

    Ok(vec![
        ("chat", chat),
        ("agent", agent),
        ("queued", queued),
        ("interrupted", interrupted),
        ("hosted", hosted),
    ])
}

fn confirm_isolated(root: &Path) -> TestResult<PathBuf> {
    let root = fs::canonicalize(root)?;
    let home = fs::canonicalize(std::env::var("HOME")?)?;
    let store = SqliteSessionRepository::default_data_directory()?.join("sessions.sqlite3");
    eprintln!(
        "carry seed: HOME={} store={}",
        home.display(),
        store.display()
    );
    for (name, path) in [
        ("HOME", home.clone()),
        ("store", store.clone()),
        ("NAKODE_HOME", PathBuf::from(std::env::var("NAKODE_HOME")?)),
        (
            "NAKODE_CONTROL_DIR",
            PathBuf::from(std::env::var("NAKODE_CONTROL_DIR")?),
        ),
    ] {
        if !path.starts_with(&root) {
            return Err(format!("{name} {} is outside {}", path.display(), root.display()).into());
        }
    }
    // A second home of the rehearsal writes into the one store, as the old version's homes did.
    if store.exists() && std::env::var("CARRY_SHARED_STORE").as_deref() != Ok("1") {
        return Err(format!("{} already exists; use a fresh root", store.display()).into());
    }
    Ok(store)
}

/// The stub SDK (on `PATH` through the proof's fake `npm`) keeps the conversation the way Claude
/// Code does, so the new Engine can only continue it by resuming this same Claude session.
async fn seed_claude_session(
    client: &NakodeClient,
    workspace_id: &str,
    folder: &Path,
) -> TestResult<String> {
    sign_in_to_claude(client).await?;
    wait_for_model(client, CLAUDE_MODEL).await?;

    let request = api::CreateSessionRequest {
        workspace_id: workspace_id.to_owned(),
        title: Some("Carry Claude".to_owned()),
        model_id: Some(CLAUDE_MODEL.to_owned()),
        working_directory: Some(folder.to_string_lossy().into_owned()),
        profile_id: Some(PROFILE.to_owned()),
        bridge: Some(api::SessionBridgeIntent {
            kind: api::OrchestratorKind::Chat as i32,
            lifecycle: api::BridgeLifecycle::Open as i32,
            display_title: "Carry Claude".to_owned(),
        }),
        ..Default::default()
    };
    let claude = client.create_session_request(request).await?;
    eprintln!("carry seed: created Carry Claude = {claude}");
    prompt_and_wait(client, &claude, "First Claude turn before cutover").await?;
    prompt_and_wait(client, &claude, "Second Claude turn before cutover").await?;
    Ok(claude)
}

/// A synthetic brokered Claude sign-in: an access token used as it is and never refreshed, so no
/// OAuth endpoint is contacted. The stub SDK ignores it.
async fn sign_in_to_claude(client: &NakodeClient) -> TestResult {
    client
        .add_provider_account(api::AddProviderAccountRequest {
            mutation: None,
            provider_id: "claude-agent".to_owned(),
            label: "Carry proof".to_owned(),
        })
        .await?;
    let account_id = client
        .list_provider_accounts("", "claude-agent")
        .await?
        .into_iter()
        .next()
        .ok_or("no Claude account")?
        .account_id;
    let expires_at_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)?
        .as_millis()
        + 3_600_000;
    client
        .set_provider_account_credential(api::SetProviderAccountCredentialRequest {
            mutation: None,
            provider_id: "claude-agent".to_owned(),
            account_id,
            kind: "oauth_brokered".to_owned(),
            credential: json!({
                "access_token": "carry-proof-fixture-only",
                "expires_at_ms": expires_at_ms,
            })
            .to_string(),
        })
        .await?;
    client
        .set_provider_enabled(api::SetProviderEnabledRequest {
            mutation: None,
            provider_id: "claude-agent".to_owned(),
            enabled: true,
        })
        .await?;
    Ok(())
}

async fn wait_for_model(client: &NakodeClient, model: &str) -> TestResult {
    let started = Instant::now();
    loop {
        if let Ok(state) = client.get_workspace("", None).await
            && state.models.iter().any(|candidate| candidate.id == model)
        {
            return Ok(());
        }
        if started.elapsed() > TURN_LIMIT {
            let state = client.get_workspace("", None).await?;
            let models = state
                .models
                .iter()
                .map(|candidate| &candidate.id)
                .collect::<Vec<_>>();
            return Err(format!(
                "{model} never became available; models {models:?}; providers {:#?}",
                state.providers
            )
            .into());
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

fn start_service(binary: &Path, root: &Path) -> TestResult<PathBuf> {
    let output = Command::new(binary)
        .arg("endpoint")
        .current_dir(root)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .output()?;
    if !output.status.success() {
        return Err(format!(
            "endpoint failed: {}",
            String::from_utf8_lossy(&output.stderr)
        )
        .into());
    }
    let stdout = String::from_utf8(output.stdout)?;
    let line = stdout
        .lines()
        .rev()
        .find(|line| !line.trim().is_empty())
        .ok_or("no descriptor")?;
    let descriptor: Value = serde_json::from_str(line)?;
    let endpoint = descriptor["endpoint"]
        .as_str()
        .ok_or("descriptor has no endpoint")?;
    Ok(PathBuf::from(endpoint))
}

fn stop_service(binary: &Path, root: &Path) -> TestResult {
    let output = Command::new(binary)
        .arg("stop")
        .current_dir(root)
        .output()?;
    eprintln!(
        "carry seed: stop exited {} stdout={} stderr={}",
        output.status,
        String::from_utf8_lossy(&output.stdout).trim(),
        String::from_utf8_lossy(&output.stderr).trim()
    );
    Ok(())
}

async fn wait_for_workspace(client: &NakodeClient) -> TestResult<api::WorkspaceState> {
    let started = Instant::now();
    loop {
        if let Ok(state) = client.get_workspace("", None).await
            && state
                .models
                .iter()
                .any(|model| model.id.ends_with("/fixture-model"))
        {
            return Ok(state);
        }
        if started.elapsed() > TURN_LIMIT {
            return Err("fixture provider never became ready".into());
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

async fn create(
    client: &NakodeClient,
    workspace_id: &str,
    title: &str,
    kind: api::OrchestratorKind,
    directory: &Path,
    parent: Option<&str>,
) -> TestResult<String> {
    let request = api::CreateSessionRequest {
        workspace_id: workspace_id.to_owned(),
        title: Some(title.to_owned()),
        working_directory: Some(directory.to_string_lossy().into_owned()),
        profile_id: Some(PROFILE.to_owned()),
        parent_session_id: parent.map(str::to_owned),
        bridge: Some(api::SessionBridgeIntent {
            kind: kind as i32,
            lifecycle: api::BridgeLifecycle::Open as i32,
            display_title: title.to_owned(),
        }),
        ..Default::default()
    };
    let id = client.create_session_request(request).await?;
    eprintln!("carry seed: created {title} = {id}");
    Ok(id)
}

async fn create_with_external_tool(
    client: &NakodeClient,
    workspace_id: &str,
    directory: &Path,
) -> TestResult<String> {
    let request = api::CreateSessionRequest {
        workspace_id: workspace_id.to_owned(),
        title: Some("Carry Hosted Tool".to_owned()),
        working_directory: Some(directory.to_string_lossy().into_owned()),
        profile_id: Some(PROFILE.to_owned()),
        bridge: Some(api::SessionBridgeIntent {
            kind: api::OrchestratorKind::Chat as i32,
            lifecycle: api::BridgeLifecycle::Open as i32,
            display_title: "Carry Hosted Tool".to_owned(),
        }),
        tools: Some(api::SessionToolConfiguration {
            tools: vec![api::ExternalToolDefinition {
                name: "fstack_ticket_note".to_owned(),
                description: "Add a note to the ticket".to_owned(),
                input_schema_json: r#"{"type":"object","properties":{}}"#.to_owned(),
            }],
            ..Default::default()
        }),
        ..Default::default()
    };
    let id = client.create_session_request(request).await?;
    eprintln!("carry seed: created Carry Hosted Tool = {id}");
    Ok(id)
}

async fn create_cursor_session(
    client: &NakodeClient,
    workspace_id: &str,
    directory: &Path,
) -> TestResult<String> {
    let request = api::CreateSessionRequest {
        workspace_id: workspace_id.to_owned(),
        title: Some("Carry Cursor".to_owned()),
        model_id: Some("cursor-sdk/auto".to_owned()),
        working_directory: Some(directory.to_string_lossy().into_owned()),
        profile_id: Some(PROFILE.to_owned()),
        ..Default::default()
    };
    let result = client.create_session_request(request).await;
    eprintln!("carry seed: cursor session {result:?}");
    Ok(result?)
}

fn prompt_input(text: &str) -> api::PromptInput {
    api::PromptInput {
        text: text.to_owned(),
        attachments: Vec::new(),
    }
}

async fn send(client: &NakodeClient, session: &str, text: &str) -> TestResult {
    client
        .send_prompt(session, prompt_input(text), None)
        .await?;
    Ok(())
}

async fn prompt_and_wait(client: &NakodeClient, session: &str, text: &str) -> TestResult {
    let before = client
        .get_session(session)
        .await?
        .last_turn
        .map(|turn| turn.id);
    send(client, session, text).await?;
    wait_until(client, session, text, |state| {
        state.active_turn.is_none()
            && state.queue.is_empty()
            && state.last_turn.as_ref().map(|turn| &turn.id) != before.as_ref()
    })
    .await
}

async fn wait_until(
    client: &NakodeClient,
    session: &str,
    what: &str,
    condition: impl Fn(&api::SessionState) -> bool,
) -> TestResult {
    let started = Instant::now();
    loop {
        let state = client.get_session(session).await?;
        if condition(&state) {
            return Ok(());
        }
        if started.elapsed() > TURN_LIMIT {
            return Err(format!("timed out waiting for {what} on {session}: {state:#?}").into());
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// Everything the proof compares after the new Engine opens the store.
async fn describe(client: &NakodeClient, label: &str, session: &str) -> TestResult<Value> {
    let state = client.get_session(session).await?;
    let entries = full_transcript(client, session).await?;
    Ok(json!({
        "label": label,
        "id": session,
        "title": state.title,
        "working_directory": state.working_directory,
        "parent_session_id": state.parent_session_id,
        "provider": state.selected_provider_id,
        "model": state.selected_model_id,
        "active_turn": state.active_turn.as_ref().map(|turn| json!({"id": turn.id, "status": turn.status})),
        "last_turn": state.last_turn.as_ref().map(|turn| json!({"id": turn.id, "status": turn.status})),
        "queue": state.queue.iter().map(|item| item.text.clone()).collect::<Vec<_>>(),
        "external_tool_calls": state.external_tool_calls.iter().map(|call| call.name.clone()).collect::<Vec<_>>(),
        "entries": entries,
    }))
}

async fn full_transcript(client: &NakodeClient, session: &str) -> TestResult<Vec<Value>> {
    let mut entries = Vec::new();
    let mut before = None;
    loop {
        let page = client
            .get_transcript_page(api::GetTranscriptPageRequest {
                owner_kind: api::TranscriptOwnerKind::Session as i32,
                owner_id: session.to_owned(),
                before_entry_id: before.clone(),
                limit: 50,
            })
            .await?;
        let mut older = page
            .entries
            .iter()
            .map(|entry| {
                json!({
                    "id": entry.id,
                    "kind": entry.kind,
                    "status": entry.status,
                    "title": entry.title,
                    "body_sha256": entry.body_sha256,
                    "body_total_bytes": entry.body_total_bytes,
                    "body_complete": entry.body_start_byte == 0
                        && entry.body.len() as u64 == entry.body_total_bytes,
                })
            })
            .collect::<Vec<_>>();
        older.append(&mut entries);
        entries = older;
        match (page.has_earlier, page.next_before_entry_id) {
            (true, Some(next)) => before = Some(next),
            _ => return Ok(entries),
        }
    }
}
