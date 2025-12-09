use std::cmp::Ordering;
use std::collections::{HashMap, HashSet};

// 1. DATA STRUCTURES & MESSAGES
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct ProposalId {
    pub round: u64,
    pub node_id: u64,
}

// Order by Round first, then Node ID to break ties
impl PartialOrd for ProposalId {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for ProposalId {
    fn cmp(&self, other: &Self) -> Ordering {
        self.round.cmp(&other.round).then(self.node_id.cmp(&other.node_id))
    }
}

type Value = String;

#[derive(Debug, Clone)]
pub enum PaxosMessage {
    // Phase 1a
    Prepare { 
        proposal_id: ProposalId 
    },
    // Phase 1b
    Promise { 
        proposal_id: ProposalId, 
        last_accepted_id: Option<ProposalId>, 
        last_accepted_value: Option<Value> 
    },
    // Phase 2a
    AcceptRequest { 
        proposal_id: ProposalId, 
        value: Value 
    },
    // Phase 2b
    Accepted { 
        proposal_id: ProposalId, 
        value: Value 
    },
    // Rejection
    Nack { 
        proposal_id: ProposalId, 
        highest_seen: ProposalId 
    },
}

// 2. ACCEPTOR STATE
#[derive(Debug)]
pub struct AcceptorState {
    pub promised_id: Option<ProposalId>,
    pub accepted_id: Option<ProposalId>,
    pub accepted_value: Option<Value>,
}

impl AcceptorState {
    pub fn new() -> Self {
        Self {
            promised_id: None,
            accepted_id: None,
            accepted_value: None,
        }
    }

    pub fn handle_prepare(&mut self, proposal_id: ProposalId) -> PaxosMessage {
        if let Some(promised) = self.promised_id {
            if proposal_id < promised {
                return PaxosMessage::Nack { 
                    proposal_id, 
                    highest_seen: promised 
                };
            }
        }
        
        self.promised_id = Some(proposal_id);
        
        PaxosMessage::Promise {
            proposal_id,
            last_accepted_id: self.accepted_id,
            last_accepted_value: self.accepted_value.clone(),
        }
    }

    pub fn handle_accept_request(&mut self, proposal_id: ProposalId, value: Value) -> PaxosMessage {
        if let Some(promised) = self.promised_id {
            if proposal_id < promised {
                return PaxosMessage::Nack { 
                    proposal_id, 
                    highest_seen: promised 
                };
            }
        }

        self.promised_id = Some(proposal_id);
        self.accepted_id = Some(proposal_id);
        self.accepted_value = Some(value.clone());

        PaxosMessage::Accepted {
            proposal_id,
            value,
        }
    }
}

// 3. PROPOSER STATE
#[derive(Debug)]
pub struct ProposerState {
    pub my_node_id: u64,
    pub current_round: u64,
    pub active_proposal: Option<ProposalId>,
    pub desired_value: Option<Value>,
    
    // Store promises received for the current proposal
    pub promises_received: HashSet<u64>, // set of node_ids that promised
    pub highest_accepted_id_seen: Option<ProposalId>,
    pub value_to_propose: Option<Value>,
    
    pub cluster_size: usize,
}

impl ProposerState {
    pub fn new(node_id: u64, cluster_size: usize) -> Self {
        Self {
            my_node_id: node_id,
            current_round: 0,
            active_proposal: None,
            desired_value: None,
            promises_received: HashSet::new(),
            highest_accepted_id_seen: None,
            value_to_propose: None,
            cluster_size,
        }
    }

    pub fn prepare(&mut self, value: Value) -> PaxosMessage {
        self.current_round += 1;
        self.desired_value = Some(value.clone());
        // Default to our value, unless we hear otherwise from acceptors
        self.value_to_propose = Some(value); 
        self.promises_received.clear();
        self.highest_accepted_id_seen = None;

        let pid = ProposalId {
            round: self.current_round,
            node_id: self.my_node_id,
        };
        self.active_proposal = Some(pid);

        PaxosMessage::Prepare { proposal_id: pid }
    }

    pub fn handle_promise(&mut self, 
                          proposal_id: ProposalId,
                          from_node_id: u64, // In real life, msg has sender ID
                          last_accepted_id: Option<ProposalId>, 
                          last_accepted_val: Option<Value>) -> Option<PaxosMessage> {
        
        // Ignore stale promises
        if Some(proposal_id) != self.active_proposal {
            return None;
        }

        // Record promise
        self.promises_received.insert(from_node_id);

        // Update value_to_propose if the acceptor had already accepted something higher
        if let (Some(acc_id), Some(acc_val)) = (last_accepted_id, last_accepted_val) {
            if self.highest_accepted_id_seen.is_none() || acc_id > self.highest_accepted_id_seen.unwrap() {
                self.highest_accepted_id_seen = Some(acc_id);
                self.value_to_propose = Some(acc_val);
            }
        }

        // Check Quorum
        let quorum = self.cluster_size / 2 + 1;
        if self.promises_received.len() == quorum {
             // We just hit quorum. Send AcceptRequest.
             // In a real system, we might ensure we only send this once per round.
             if let Some(val) = &self.value_to_propose {
                 return Some(PaxosMessage::AcceptRequest {
                     proposal_id: self.active_proposal.unwrap(),
                     value: val.clone(),
                 });
             }
        }
        
        None
    }
}

// 4. NODE (Aggregates Roles)
pub struct PaxosNode {
    pub id: u64,
    pub acceptor: AcceptorState,
    pub proposer: ProposerState,
    pub learned_value: Option<Value>,
    pub accepted_counts: HashMap<String, usize>,
}

impl PaxosNode {
    pub fn new(id: u64, cluster_size: usize) -> Self {
        Self {
            id,
            acceptor: AcceptorState::new(),
            proposer: ProposerState::new(id, cluster_size),
            learned_value: None,
            accepted_counts: HashMap::new(),
        }
    }

    // This simulates the "Network Dispatcher" on the node
    pub fn handle_message(&mut self, msg: PaxosMessage) -> Option<PaxosMessage> {
        match msg {
            PaxosMessage::Prepare { proposal_id } => {
                // Acceptors respond to Prepares
                Some(self.acceptor.handle_prepare(proposal_id))
            }
            PaxosMessage::Promise { proposal_id, last_accepted_id, last_accepted_value } => {
                self.proposer.handle_promise(proposal_id, 999 /* dummy sender */, last_accepted_id, last_accepted_value)
            }
            PaxosMessage::AcceptRequest { proposal_id, value } => {
                Some(self.acceptor.handle_accept_request(proposal_id, value))
            }
            PaxosMessage::Accepted { value, .. } => {
                // Everyone learns
                *self.accepted_counts.entry(value.clone()).or_insert(0) += 1;
                
                let quorum = self.proposer.cluster_size / 2 + 1;
                if self.accepted_counts[&value] >= quorum && self.learned_value.is_none() {
                    self.learned_value = Some(value.clone());
                    println!("🎉 Node {} reached consensus! Learned value: '{}'", self.id, value);
                }
                None
            }
            PaxosMessage::Nack { .. } => {
                None
            },
        }
    }
}

// 5. MAIN SIMULATION
fn main() {
    println!("--- Starting Paxos Simulation ---");
    let cluster_size = 3;
    let mut nodes = vec![
        PaxosNode::new(0, cluster_size),
        PaxosNode::new(1, cluster_size),
        PaxosNode::new(2, cluster_size),
    ];

    // STEP 1: Node 0 wants to propose "Hello"
    println!("\n[Step 1] Node 0 starts Phase 1 (Prepare)");
    let prepare_msg = nodes[0].proposer.prepare("Hello".to_string());
    println!(" -> Node 0 broadcasting: {:?}", prepare_msg);

    // STEP 2: Broadcast Prepare to ALL nodes (Acceptors)
    println!("\n[Step 2] Acceptors receive Prepare & reply with Promise");
    let mut promise_messages = Vec::new();
    
    for node in &mut nodes {
        if let Some(reply) = node.handle_message(prepare_msg.clone()) {
            if matches!(reply, PaxosMessage::Promise { .. }) {
                println!(" -> Node {} replied: {:?}", node.id, reply);
                promise_messages.push((node.id, reply));
            }
        }
    }

    // STEP 3: Proposer (Node 0) processes Promises
    println!("\n[Step 3] Node 0 collects Promises");
    let mut accept_request = None;

    for (from_node_id, msg) in promise_messages {
        if let PaxosMessage::Promise { proposal_id, last_accepted_id, last_accepted_value } = msg {
            // We explicitly pass the node_id here so the proposer can track quorum correctly
            let response = nodes[0].proposer.handle_promise(
                proposal_id, 
                from_node_id, 
                last_accepted_id, 
                last_accepted_value
            );
            
            if let Some(req) = response {
                println!(" -> Quorum reached! Node 0 proposing: {:?}", req);
                accept_request = Some(req);
                break; // We only need to trigger this once
            }
        }
    }

    // STEP 4: Broadcast AcceptRequest to ALL nodes
    if let Some(req) = accept_request {
        println!("\n[Step 4] Broadcasting AcceptRequest");
        let mut accepted_messages = Vec::new();

        for node in &mut nodes {
            if let Some(reply) = node.handle_message(req.clone()) {
                if matches!(reply, PaxosMessage::Accepted { .. }) {
                    println!(" -> Node {} accepted: {:?}", node.id, reply);
                    accepted_messages.push(reply);
                }
            }
        }

        // STEP 5: Broadcast Accepted messages to ALL nodes (Learners)
        println!("\n[Step 5] Broadcasting Accepted messages (Learning Phase)");
        for accepted_msg in accepted_messages {
            for node in &mut nodes {
                // Everyone processes the accepted msg to count votes
                node.handle_message(accepted_msg.clone());
            }
        }
    } else {
        println!("Consensus failed: Quorum not reached in Phase 1.");
    }

    println!("\n--- Simulation Summary ---");
    for node in &nodes {
        println!("Node {}: {:?}", node.id, node.learned_value);
    }
}