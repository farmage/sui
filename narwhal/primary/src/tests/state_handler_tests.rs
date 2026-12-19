// Copyright(C) Facebook, Inc. and its affiliates.
// Copyright (c) Mysten Labs, Inc.
// SPDX-License-Identifier: Apache-2.0
use super::*;
use crate::consensus::LeaderSwapTable;
use fastcrypto::{
    serde_helpers::ToFromByteArray,
    traits::{KeyPair, ToFromBytes},
};

use prometheus::Registry;
use test_utils::CommitteeFixture;

#[tokio::test]
async fn dkg() {
    telemetry_subscribers::init_for_testing();

    let fixture = CommitteeFixture::builder()
        .stake_distribution(vec![2500, 2500, 2500, 2500].into())
        .build();
    let committee = fixture.committee();

    let leader_schedule = LeaderSchedule::new(committee.clone(), LeaderSwapTable::default());
    let protocol_config = test_utils::latest_protocol_version();

    // RandomnessState elements for each authority.
    let mut vss_key_outputs = Vec::new();
    let mut randomness_states = Vec::new();
    let mut rx_system_messages_channels = Vec::new();

    for authority in fixture.authorities() {
        let network = test_utils::test_network(authority.network_keypair(), authority.address());
        let randomness_store = RandomnessStore::new_for_tests();
        let metrics = Arc::new(PrimaryMetrics::new(&Registry::new()));
        let vss_key_output = Arc::new(OnceLock::new());

        let (tx_system_messages, rx_system_messages) = test_utils::test_channel!(1);

        let randomness_private_key = RandomnessPrivateKey::from(
            fastcrypto::groups::bls12381::Scalar::from_byte_array(
                authority
                    .keypair()
                    .copy()
                    .private()
                    .as_bytes()
                    .try_into()
                    .expect("key length should match"),
            )
            .expect("should work to convert BLS key to Scalar"),
        );
        let randomness_state = RandomnessState::try_new(
            &ChainIdentifier::unknown(),
            &protocol_config,
            committee.clone(),
            authority.id(),
            randomness_private_key,
            leader_schedule.clone(),
            network,
            vss_key_output.clone(),
            tx_system_messages,
            randomness_store,
            metrics,
        )
        .unwrap();

        vss_key_outputs.push(vss_key_output);
        rx_system_messages_channels.push(rx_system_messages);
        randomness_states.push(randomness_state);
    }

    // Generate and distribute Messages.
    type DkgG = <ThresholdBls12381MinSig as ThresholdBls>::Public;
    let mut dkg_messages = Vec::new();
    for i in 0..randomness_states.len() {
        randomness_states[i].start_dkg().await;

        let dkg_message = rx_system_messages_channels[i].recv().await.unwrap();
        match dkg_message {
            SystemMessage::DkgMessage(bytes) => {
                let msg: fastcrypto_tbls::dkg::Message<DkgG, DkgG> =
                    bcs::from_bytes(&bytes).expect("DKG message deserialization should not fail");
                assert_eq!(msg.sender, fixture.authority(i).id().0);
                dkg_messages.push(msg);
            }
            _ => panic!("wrong type of message sent"),
        }
    }
    for randomness_state in randomness_states.iter_mut() {
        for dkg_message in dkg_messages.iter().cloned() {
            randomness_state.add_message(dkg_message);
        }
        randomness_state.advance_dkg().await;
    }

    // Generate and distribute Confirmations.
    let mut dkg_confirmations = Vec::new();
    for (i, channel) in rx_system_messages_channels.iter_mut().enumerate() {
        let dkg_confirmation = channel.recv().await.unwrap();
        match dkg_confirmation {
            SystemMessage::DkgConfirmation(bytes) => {
                let conf: fastcrypto_tbls::dkg::Confirmation<DkgG> = bcs::from_bytes(&bytes)
                    .expect("DKG confirmation deserialization should not fail");
                assert_eq!(conf.sender, fixture.authority(i).id().0);
                dkg_confirmations.push(conf);
            }
            _ => panic!("wrong type of message sent"),
        }
    }
    for randomness_state in randomness_states.iter_mut() {
        for dkg_confirmation in dkg_confirmations.iter().cloned() {
            randomness_state.add_confirmation(dkg_confirmation);
        }
        randomness_state.advance_dkg().await;
    }

    // Verify DKG completed.
    for vss_key_output in vss_key_outputs {
        vss_key_output.get().expect("VSS key should be generated");
    }
}

#[tokio::test]
async fn resume_from_store() {
    telemetry_subscribers::init_for_testing();

    let fixture = CommitteeFixture::builder()
        .stake_distribution(vec![2500, 2500, 2500, 2500].into())
        .build();
    let committee = fixture.committee();

    let leader_schedule = LeaderSchedule::new(committee.clone(), LeaderSwapTable::default());
    let protocol_config = test_utils::latest_protocol_version();

    // RandomnessState elements for each authority.
    let mut vss_key_outputs = Vec::new();
    let mut randomness_stores = Vec::new();
    let mut randomness_states = Vec::new();
    let mut rx_system_messages_channels = Vec::new();

    for authority in fixture.authorities() {
        let network = test_utils::test_network(authority.network_keypair(), authority.address());
        let randomness_store = RandomnessStore::new_for_tests();
        randomness_stores.push(randomness_store.clone());
        let vss_key_output = Arc::new(OnceLock::new());
        let metrics = Arc::new(PrimaryMetrics::new(&Registry::new()));

        let (tx_system_messages, rx_system_messages) = test_utils::test_channel!(2);

        let randomness_private_key = RandomnessPrivateKey::from(
            fastcrypto::groups::bls12381::Scalar::from_byte_array(
                authority
                    .keypair()
                    .copy()
                    .private()
                    .as_bytes()
                    .try_into()
                    .expect("key length should match"),
            )
            .expect("should work to convert BLS key to Scalar"),
        );
        let randomness_state = RandomnessState::try_new(
            &ChainIdentifier::unknown(),
            &protocol_config,
            committee.clone(),
            authority.id(),
            randomness_private_key,
            leader_schedule.clone(),
            network,
            vss_key_output.clone(),
            tx_system_messages,
            randomness_store,
            metrics,
        )
        .unwrap();

        vss_key_outputs.push(vss_key_output);
        rx_system_messages_channels.push(rx_system_messages);
        randomness_states.push(randomness_state);
    }

    // Generate and distribute Messages.
    type DkgG = <ThresholdBls12381MinSig as ThresholdBls>::Public;
    let mut dkg_messages = Vec::new();
    for i in 0..randomness_states.len() {
        randomness_states[i].start_dkg().await;

        let dkg_message = rx_system_messages_channels[i].recv().await.unwrap();
        match dkg_message {
            SystemMessage::DkgMessage(bytes) => {
                let msg: fastcrypto_tbls::dkg::Message<DkgG, DkgG> =
                    bcs::from_bytes(&bytes).expect("DKG message deserialization should not fail");
                assert_eq!(msg.sender, fixture.authority(i).id().0);
                dkg_messages.push(msg);
            }
            _ => panic!("wrong type of message sent"),
        }
    }
    for randomness_state in randomness_states.iter_mut() {
        for dkg_message in dkg_messages.iter().cloned() {
            randomness_state.add_message(dkg_message);
        }
        randomness_state.advance_dkg().await;
    }

    // Collect generated Confirmations before simulated crash.
    let mut dkg_confirmations = Vec::new();
    for (i, channel) in rx_system_messages_channels.iter_mut().enumerate() {
        let dkg_confirmation = channel.recv().await.unwrap();
        match dkg_confirmation {
            SystemMessage::DkgConfirmation(bytes) => {
                let conf: fastcrypto_tbls::dkg::Confirmation<DkgG> = bcs::from_bytes(&bytes)
                    .expect("DKG confirmation deserialization should not fail");
                assert_eq!(conf.sender, fixture.authority(i).id().0);
                dkg_confirmations.push(conf);
            }
            _ => panic!("wrong type of message sent"),
        }
    }

    // Recreate RandomnessStates using existing stores, to simulate a crash.
    randomness_states.clear();
    rx_system_messages_channels.clear();
    for (i, authority) in fixture.authorities().enumerate() {
        let network = test_utils::test_network(authority.network_keypair(), authority.address());
        let (tx_system_messages, rx_system_messages) = test_utils::test_channel!(2);
        let metrics = Arc::new(PrimaryMetrics::new(&Registry::new()));

        let randomness_private_key = RandomnessPrivateKey::from(
            fastcrypto::groups::bls12381::Scalar::from_byte_array(
                authority
                    .keypair()
                    .copy()
                    .private()
                    .as_bytes()
                    .try_into()
                    .expect("key length should match"),
            )
            .expect("should work to convert BLS key to Scalar"),
        );
        let mut randomness_state = RandomnessState::try_new(
            &ChainIdentifier::unknown(),
            &protocol_config,
            committee.clone(),
            authority.id(),
            randomness_private_key,
            leader_schedule.clone(),
            network,
            vss_key_outputs[i].clone(),
            tx_system_messages,
            randomness_stores[i].clone(),
            metrics,
        )
        .unwrap();
        // called by StateHandler::run on restart
        randomness_state.start_dkg().await;
        randomness_state.advance_dkg().await;

        rx_system_messages_channels.push(rx_system_messages);
        randomness_states.push(randomness_state);
    }

    // Verify Confirmations were resent after re-start.
    for (i, channel) in rx_system_messages_channels.iter_mut().enumerate() {
        loop {
            if let SystemMessage::DkgConfirmation(bytes) = channel.recv().await.unwrap() {
                let conf: fastcrypto_tbls::dkg::Confirmation<DkgG> = bcs::from_bytes(&bytes)
                    .expect("DKG confirmation deserialization should not fail");
                assert_eq!(conf.sender, fixture.authority(i).id().0);
                break;
            }
        }
    }

    // Distribute Confirmations.
    for randomness_state in randomness_states.iter_mut() {
        for dkg_confirmation in dkg_confirmations.iter().cloned() {
            randomness_state.add_confirmation(dkg_confirmation);
        }
        randomness_state.advance_dkg().await;
    }

    // Verify DKG completed.
    for vss_key_output in vss_key_outputs {
        vss_key_output.get().expect("VSS key should be generated");
    }
}

fn dkg_test_nodes(stakes: &[u16]) -> Vec<nodes::Node<EncG>> {
    let mut rng = rand::thread_rng();
    stakes
        .iter()
        .enumerate()
        .map(|(i, stake)| nodes::Node::<EncG> {
            id: i as u16,
            pk: fastcrypto_tbls::ecies::PublicKey::from_private_key(
                &fastcrypto_tbls::ecies::PrivateKey::<EncG>::new(&mut rng),
            ),
            weight: *stake,
        })
        .collect()
}

fn dkg_test_validity_threshold(stakes: &[u16]) -> u16 {
    let total: u32 = stakes.iter().map(|s| *s as u32).sum();
    ((total - 1) / 3 + 1) as u16
}

fn dkg_test_weights(nodes: &nodes::Nodes<EncG>) -> Vec<(u16, u16)> {
    nodes.iter().map(|node| (node.id, node.weight)).collect()
}

#[test]
fn dkg_rejects_committees_below_three_validators() {
    for stakes in [vec![1u16], vec![1, 1]] {
        let err = dkg_nodes_and_threshold(
            dkg_test_nodes(&stakes),
            0,
            dkg_test_validity_threshold(&stakes),
            800,
        )
        .err()
        .expect("committee below 3 validators should be rejected");
        assert!(err.contains("too small for DKG"), "{err}");
    }
}

#[test]
fn dkg_three_validators_keep_weights_and_threshold() {
    let stakes = [1u16, 1, 1];
    let (nodes, t) = dkg_nodes_and_threshold(
        dkg_test_nodes(&stakes),
        1,
        dkg_test_validity_threshold(&stakes),
        800,
    )
    .unwrap();
    assert_eq!(t, 1);
    assert_eq!(nodes.total_weight(), 3);
    assert_eq!(dkg_test_weights(&nodes), vec![(0, 1), (1, 1), (2, 1)]);
}

#[test]
fn dkg_small_committees_skip_reduction() {
    for n in [4usize, 7, 16] {
        let stakes = vec![1000u16; n];
        let (nodes, t) = dkg_nodes_and_threshold(
            dkg_test_nodes(&stakes),
            0,
            dkg_test_validity_threshold(&stakes),
            800,
        )
        .unwrap();
        assert_eq!(t, dkg_test_validity_threshold(&stakes), "n={n}");
        assert_eq!(nodes.total_weight(), 1000 * n as u32, "n={n}");
        assert!(
            dkg_test_weights(&nodes).iter().all(|(_, w)| *w == 1000),
            "n={n}"
        );
    }
}

#[test]
fn dkg_small_committee_with_unit_stakes_is_not_collapsed() {
    let stakes = vec![1u16; 16];
    let (nodes, t) = dkg_nodes_and_threshold(
        dkg_test_nodes(&stakes),
        0,
        dkg_test_validity_threshold(&stakes),
        800,
    )
    .unwrap();
    assert_eq!(t, 6);
    assert_eq!(nodes.total_weight(), 16);
    assert!(dkg_test_weights(&nodes).iter().all(|(_, w)| *w == 1));
}

#[test]
fn dkg_boundary_17_validators_uses_reduction() {
    let stakes = vec![1000u16; 17];
    let validity = dkg_test_validity_threshold(&stakes);
    let (nodes, t) = dkg_nodes_and_threshold(dkg_test_nodes(&stakes), 0, validity, 800).unwrap();
    // Reduction divides by 40, so each weight becomes 25 and the threshold becomes ceil(t / 40).
    assert_eq!(t, validity / 40 + (validity % 40 != 0) as u16);
    assert_eq!(nodes.total_weight(), 25 * 17);
    assert!(dkg_test_weights(&nodes).iter().all(|(_, w)| *w == 25));
    assert!(nodes.total_weight() > t as u32);
}

#[test]
fn dkg_17_unit_stakes_rejected_after_collapse() {
    let stakes = vec![1u16; 17];
    let err = dkg_nodes_and_threshold(
        dkg_test_nodes(&stakes),
        0,
        dkg_test_validity_threshold(&stakes),
        800,
    )
    .err()
    .expect("reduction collapses unit stakes to zero");
    assert!(err.contains("does not exceed threshold"), "{err}");
}

#[test]
fn dkg_large_committee_local_authority_zero_weight_rejected() {
    let mut stakes = vec![1000u16; 17];
    stakes[0] = 1;
    let err = dkg_nodes_and_threshold(
        dkg_test_nodes(&stakes),
        0,
        dkg_test_validity_threshold(&stakes),
        800,
    )
    .err()
    .expect("local authority reduced to zero weight should be rejected");
    assert!(err.contains("zero weight after reduction"), "{err}");
}

#[test]
fn dkg_unequal_stakes_small_committee_preserved() {
    let stakes = [1u16, 5, 10, 2];
    let (nodes, t) = dkg_nodes_and_threshold(
        dkg_test_nodes(&stakes),
        2,
        dkg_test_validity_threshold(&stakes),
        800,
    )
    .unwrap();
    assert_eq!(t, dkg_test_validity_threshold(&stakes));
    assert_eq!(nodes.total_weight(), 18);
    assert!(nodes.total_weight() > t as u32);
    assert_eq!(
        dkg_test_weights(&nodes),
        vec![(0, 1), (1, 5), (2, 10), (3, 2)]
    );
}

#[test]
fn dkg_zero_stake_small_committee_rejected() {
    let stakes = [0u16, 1, 1];
    let err = dkg_nodes_and_threshold(
        dkg_test_nodes(&stakes),
        1,
        dkg_test_validity_threshold(&[1, 1, 1]),
        800,
    )
    .err()
    .expect("zero stake validator should be rejected");
    assert!(err.contains("zero stake"), "{err}");
}

#[test]
fn dkg_result_is_deterministic_across_input_order() {
    let stakes = [1u16, 5, 10, 2];
    let nodes = dkg_test_nodes(&stakes);
    let mut reversed = nodes.clone();
    reversed.reverse();
    let validity = dkg_test_validity_threshold(&stakes);
    let (a, ta) = dkg_nodes_and_threshold(nodes, 1, validity, 800).unwrap();
    let (b, tb) = dkg_nodes_and_threshold(reversed, 1, validity, 800).unwrap();
    assert_eq!(ta, tb);
    assert_eq!(a, b);
    let full_nodes = |ns: &nodes::Nodes<EncG>| {
        ns.iter()
            .map(|node| (node.id, node.weight, node.pk.clone()))
            .collect::<Vec<_>>()
    };
    assert_eq!(full_nodes(&a), full_nodes(&b));
}
