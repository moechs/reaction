use std::env::set_current_dir;

use assert_fs::TempDir;
use reaction_plugin::{ActionConfig, PluginInfo, StreamConfig};
use serde_json::json;

use crate::{Plugin, key::Show, tests::insert_secret_key};

use super::{PUBLIC_KEY_A, PUBLIC_KEY_B, PUBLIC_KEY_STREAM, TEST_MUTEX, stream_ok, stream_ok_port};

#[tokio::test]
async fn conf_stream() {
    let _lock = TEST_MUTEX.lock();
    let dir = TempDir::new().unwrap();
    set_current_dir(&dir).unwrap();
    insert_secret_key().await;

    // Minimal node configuration
    let nodes = json!([{
        "public_key": PUBLIC_KEY_A,
    }]);

    // Invalid type
    assert!(
        Plugin::default()
            .load_config(
                vec![StreamConfig {
                    stream_name: "stream".into(),
                    stream_type: "clust".into(),
                    config: stream_ok().into(),
                }],
                vec![],
                vec![]
            )
            .await
            .is_err()
    );

    for (json, is_ok) in [
        (
            json!({
               "listen_port": 2048,
               "nodes": nodes,
               "message_timeout": "30m",
            }),
            Result::is_ok as fn(&_) -> bool,
        ),
        (
            // invalid time
            json!({
               "listen_port": 2048,
               "nodes": nodes,
               "message_timeout": "30pv",
            }),
            Result::is_err,
        ),
        (
            json!({
               "listen_port": 2048,
               "bind_ipv4": "0.0.0.0",
               "nodes": nodes,
               "message_timeout": "30m",
            }),
            Result::is_ok,
        ),
        (
            json!({
                   "listen_port": 2048,
                   "bind_ipv6": "::",
                   "nodes": nodes,
                   "message_timeout": "30m",
            }),
            Result::is_ok,
        ),
        (
            json!({
                   "listen_port": 2048,
                   "bind_ipv4": "0.0.0.0",
                   "bind_ipv6": "::",
                   "nodes": nodes,
                   "message_timeout": "30m",
            }),
            Result::is_ok,
        ),
        (
            json!({
                   "listen_port": 2048,
                   "bind_ipv4": null,
                   "nodes": nodes,
                   "message_timeout": "30m",
            }),
            Result::is_ok,
        ),
        (
            json!({
                   "listen_port": 2048,
                   "bind_ipv6": null,
                   "nodes": nodes,
                   "message_timeout": "30m",
            }),
            Result::is_ok,
        ),
        (
            // No bind
            json!({
                   "listen_port": 2048,
                   "bind_ipv4": null,
                   "bind_ipv6": null,
                   "nodes": nodes,
                   "message_timeout": "30m",
            }),
            Result::is_err,
        ),
        (json!({}), Result::is_err),
    ] {
        assert!(is_ok(
            &Plugin::default()
                .load_config(
                    vec![StreamConfig {
                        stream_name: "stream".into(),
                        stream_type: "cluster".into(),
                        config: json.into(),
                    }],
                    vec![],
                    vec![],
                )
                .await
        ));
    }
}

#[tokio::test]
async fn conf_action() {
    let _lock = TEST_MUTEX.lock();
    let dir = TempDir::new().unwrap();
    set_current_dir(&dir).unwrap();
    insert_secret_key().await;

    let patterns = vec!["p1".into(), "p2".into()];

    // Invalid type
    assert!(
        Plugin::default()
            .load_config(
                vec![StreamConfig {
                    stream_name: "stream".into(),
                    stream_type: "cluster".into(),
                    config: stream_ok().into(),
                }],
                vec![ActionConfig {
                    stream_name: "stream".into(),
                    filter_name: "filter".into(),
                    action_name: "action".into(),
                    action_type: "cluster_sen".into(),
                    config: json!({
                        "send": "<p1>",
                        "to": "stream",
                    })
                    .into(),
                    patterns: patterns.clone(),
                }],
                vec![]
            )
            .await
            .is_err()
    );

    for (json, is_ok) in [
        (
            json!({
                "send": "<p1>",
                "to": "stream",
            }),
            true,
        ),
        (
            json!({
                "send": "<p1>",
                "to": "stream",
                "self": true,
            }),
            true,
        ),
        (
            json!({
                "send": "<p1>",
                "to": "stream",
                "self": false,
            }),
            true,
        ),
        (
            // missing to
            json!({
                "send": "<p1>",
            }),
            false,
        ),
        (
            // missing send
            json!({
                "to": "stream",
            }),
            false,
        ),
        (
            // invalid self
            json!({
                "send": "<p1>",
                "to": "stream",
                "self": "true",
            }),
            false,
        ),
        (
            // missing conf
            json!({}),
            false,
        ),
    ] {
        let ret = Plugin::default()
            .load_config(
                vec![StreamConfig {
                    stream_name: "stream".into(),
                    stream_type: "cluster".into(),
                    config: stream_ok().into(),
                }],
                vec![ActionConfig {
                    stream_name: "stream".into(),
                    filter_name: "filter".into(),
                    action_name: "action".into(),
                    action_type: "cluster_send".into(),
                    config: json.clone().into(),
                    patterns: patterns.clone(),
                }],
                vec![],
            )
            .await;

        assert!(
            ret.is_ok() == is_ok,
            "is_ok: {is_ok}, ret: {:?}, action conf: {json:?}",
            ret.map(drop)
        );
    }
}

#[tokio::test]
async fn conf_send() {
    let _lock = TEST_MUTEX.lock();
    let dir = TempDir::new().unwrap();
    set_current_dir(&dir).unwrap();
    insert_secret_key().await;

    // No action is ok
    let res = Plugin::default()
        .load_config(
            vec![StreamConfig {
                stream_name: "stream".into(),
                stream_type: "cluster".into(),
                config: stream_ok().into(),
            }],
            vec![],
            vec![],
        )
        .await;
    assert!(res.is_ok(), "{:?}", res.map(drop));

    // An action is ok
    let res = Plugin::default()
        .load_config(
            vec![StreamConfig {
                stream_name: "stream".into(),
                stream_type: "cluster".into(),
                config: stream_ok().into(),
            }],
            vec![ActionConfig {
                stream_name: "stream".into(),
                filter_name: "filter".into(),
                action_name: "action".into(),
                action_type: "cluster_send".into(),
                config: json!({ "send": "message", "to": "stream" }).into(),
                patterns: vec![],
            }],
            vec![],
        )
        .await;
    assert!(res.is_ok(), "{:?}", res.map(drop));

    // Invalid to: option
    let res = Plugin::default()
        .load_config(
            vec![StreamConfig {
                stream_name: "stream".into(),
                stream_type: "cluster".into(),
                config: stream_ok().into(),
            }],
            vec![ActionConfig {
                stream_name: "stream".into(),
                filter_name: "filter".into(),
                action_name: "action".into(),
                action_type: "cluster_send".into(),
                config: json!({ "send": "message", "to": "stream1" }).into(),
                patterns: vec![],
            }],
            vec![],
        )
        .await;
    assert!(res.is_err(), "{:?}", res.map(drop));
}

#[tokio::test]
async fn conf_rejects_duplicate_public_key() {
    let _lock = TEST_MUTEX.lock();
    let dir = TempDir::new().unwrap();
    set_current_dir(&dir).unwrap();
    insert_secret_key().await;

    let config = json!({
        "listen_port": 2048,
        "nodes": [
            { "public_key": PUBLIC_KEY_A },
            { "public_key": PUBLIC_KEY_A },
        ],
        "message_timeout": "30m",
    });

    let res = Plugin::default()
        .load_config(
            vec![StreamConfig {
                stream_name: "stream".into(),
                stream_type: "cluster".into(),
                config: config.into(),
            }],
            vec![],
            vec![],
        )
        .await;

    assert!(res.is_err(), "{:?}", res.map(drop));
}

#[tokio::test]
async fn conf_rejects_reused_listen_port() {
    let _lock = TEST_MUTEX.lock();
    let dir = TempDir::new().unwrap();
    set_current_dir(&dir).unwrap();
    insert_secret_key().await;

    let streams = ["stream", "stream2"]
        .into_iter()
        .map(|name| StreamConfig {
            stream_name: name.into(),
            stream_type: "cluster".into(),
            config: stream_ok_port(2048).into(),
        })
        .collect();

    let res = Plugin::default().load_config(streams, vec![], vec![]).await;

    assert!(res.is_err(), "{:?}", res.map(drop));
}

#[tokio::test]
async fn conf_rejects_stream_name_with_path_separator() {
    let _lock = TEST_MUTEX.lock();
    let dir = TempDir::new().unwrap();
    set_current_dir(&dir).unwrap();
    std::fs::create_dir(dir.path().join("secret_key_bad")).unwrap();

    for name in ["bad/name", "bad\\name"] {
        let res = Plugin::default()
            .load_config(
                vec![StreamConfig {
                    stream_name: name.into(),
                    stream_type: "cluster".into(),
                    config: stream_ok().into(),
                }],
                vec![],
                vec![],
            )
            .await;

        let err = res.map(drop).unwrap_err().to_string();
        assert!(err.contains("not allowed"), "unexpected error: {err}");
    }
}

#[tokio::test]
async fn conf_ignores_own_public_keys_in_nodes() {
    let _lock = TEST_MUTEX.lock();
    let dir = TempDir::new().unwrap();
    set_current_dir(&dir).unwrap();
    insert_secret_key().await;

    let config = json!({
        "listen_port": 2048,
        "nodes": [
            { "public_key": PUBLIC_KEY_STREAM },
            { "public_key": PUBLIC_KEY_B },
            { "public_key": PUBLIC_KEY_STREAM },
        ],
        "message_timeout": "30m",
    });

    let mut plugin = Plugin::default();
    let res = plugin
        .load_config(
            vec![StreamConfig {
                stream_name: "stream".into(),
                stream_type: "cluster".into(),
                config: config.into(),
            }],
            vec![],
            vec![],
        )
        .await;

    assert!(res.is_ok(), "{:?}", res.map(drop));

    let peers: Vec<String> = plugin
        .init
        .get("stream")
        .unwrap()
        .0
        .nodes
        .keys()
        .map(|key| key.show())
        .collect();
    assert_eq!(peers, vec![PUBLIC_KEY_B.to_string()]);
}

#[tokio::test]
async fn conf_rejects_cluster_with_only_own_public_key() {
    let _lock = TEST_MUTEX.lock();
    let dir = TempDir::new().unwrap();
    set_current_dir(&dir).unwrap();
    insert_secret_key().await;

    let config = json!({
        "listen_port": 2048,
        "nodes": [{ "public_key": PUBLIC_KEY_STREAM }],
        "message_timeout": "30m",
    });

    let res = Plugin::default()
        .load_config(
            vec![StreamConfig {
                stream_name: "stream".into(),
                stream_type: "cluster".into(),
                config: config.into(),
            }],
            vec![],
            vec![],
        )
        .await;

    let err = res.map(drop).unwrap_err().to_string();
    assert!(
        err.contains("no remote nodes after ignoring its own public key"),
        "unexpected error: {err}"
    );
}

#[tokio::test]
async fn conf_accepts_empty_nodes_when_generating_secret_key() {
    let _lock = TEST_MUTEX.lock();
    let dir = TempDir::new().unwrap();
    set_current_dir(&dir).unwrap();

    let config = json!({
        "listen_port": 2048,
        "nodes": [],
        "message_timeout": "30m",
    });

    let mut plugin = Plugin::default();
    let res = plugin
        .load_config(
            vec![StreamConfig {
                stream_name: "stream".into(),
                stream_type: "cluster".into(),
                config: config.into(),
            }],
            vec![],
            vec![],
        )
        .await;

    assert!(res.is_ok(), "{:?}", res.map(drop));
    assert!(plugin.init.get("stream").unwrap().0.nodes.is_empty());
    assert!(dir.path().join("secret_key_stream.txt").exists());
}

#[tokio::test]
async fn conf_rejects_empty_nodes_when_secret_key_exists() {
    let _lock = TEST_MUTEX.lock();
    let dir = TempDir::new().unwrap();
    set_current_dir(&dir).unwrap();
    insert_secret_key().await;

    let config = json!({
        "listen_port": 2048,
        "nodes": [],
        "message_timeout": "30m",
    });

    let res = Plugin::default()
        .load_config(
            vec![StreamConfig {
                stream_name: "stream".into(),
                stream_type: "cluster".into(),
                config: config.into(),
            }],
            vec![],
            vec![],
        )
        .await;

    let err = res.map(drop).unwrap_err().to_string();
    assert!(
        err.contains("At least one remote node has to be configured"),
        "unexpected error: {err}"
    );
}
