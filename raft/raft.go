package raft

//
// This is an outline of the API that raft must expose to
// the service (or tester). See comments below for
// each of these functions for more details.
//
// rf = Make(...)
//   Create a new Raft server.
// rf.Start(command interface{}) (index, term, isleader)
//   Start agreement on a new log entry
// rf.GetState() (term, isLeader)
//   ask a Raft for its current term, and whether it thinks it is leader
// ApplyMsg
//   Each time a new entry is committed to the log, each Raft peer
//   should send an ApplyMsg to the service (or tester) in the same server.
//

import (
	"math/rand"
	"sync"
	"sync/atomic"
	"time"

	"cs351/labrpc"
)

// As each Raft peer becomes aware that successive log entries are
// committed, the peer should send an ApplyMsg to the service (or
// tester) on the same server, via the applyCh passed to Make(). Set
// CommandValid to true to indicate that the ApplyMsg contains a newly
// committed log entry.

// !!TO IMPLEMENT: Log starts at index 1
type ApplyMsg struct {
	CommandValid bool
	Command      interface{}
	CommandIndex int
}

type LogEntry struct {
	Term    int
	Command interface{}
}

type State int

const (
	Follower  State = 0
	Candidate State = 1
	Leader    State = 2
)

// A Go object implementing a single Raft peer.
type Raft struct {
	mu    sync.Mutex          // Lock to protect shared access to this peer's state
	peers []*labrpc.ClientEnd // RPC end points of all peers
	me    int                 // This peer's index into peers[]
	dead  int32               // Set by Kill()
	state State
	//persistent state on all servers
	currentTerm int
	votedFor    int
	log         []LogEntry

	//volatile state on all servers
	commitIndex int
	lastApplied int

	//volatile state on leaders
	nextIndex  []int
	matchIndex []int

	//Track AppendEntries and RequestVotes
	electionTimeout   time.Duration
	electionResetTime time.Time

	applyCh chan ApplyMsg
}

// Return currentTerm and whether this server
// believes it is the leader.
func (rf *Raft) GetState() (int, bool) {
	var term int
	var isleader bool
	rf.mu.Lock()
	defer rf.mu.Unlock()
	term = rf.currentTerm
	isleader = (rf.state == Leader)

	return term, isleader
}

// Example RequestVote RPC arguments structure.
// Field names must start with capital letters!
type RequestVoteArgs struct {
	Term         int
	CandidateID  int
	LastLogIndex int
	LastLogTerm  int
}

// Example RequestVote RPC reply structure.
// Field names must start with capital letters!
type RequestVoteReply struct {
	Term        int
	VoteGranted bool
}

// AppendEntries RPC arguments Struct
type AppendEntriesArgs struct {
	Term         int
	LeaderId     int
	PrevLogIndex int
	PrevLogTerm  int
	Entries      []LogEntry
	LeaderCommit int
}

// Example RequestVote RPC reply structure.
// Field names must start with capital letters!
type AppendEntriesReply struct {
	Term          int
	Success       bool
	ConflictTerm  int
	ConflictIndex int
}

// AppendEntries RPC Handler
func (rf *Raft) AppendEntries(args *AppendEntriesArgs, reply *AppendEntriesReply) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	//1. ignore and drop any stale requests
	if args.Term < rf.currentTerm {
		reply.Success = false
		reply.Term = rf.currentTerm
		return
	}
	//reset election timer

	//Automatically Step down to follower if current term is stale or if candidate
	if args.Term > rf.currentTerm {
		rf.becomeFollower(args.Term)
	} else if args.Term == rf.currentTerm && rf.state == Candidate {
		rf.becomeFollower(args.Term) //TODO: possibly shouldnt reset vote
	}
	rf.resetElectionTimer()
	reply.Term = rf.currentTerm
	reply.Success = false
	reply.ConflictIndex = -1
	reply.ConflictTerm = -1
	//2. reply false if log doesnt contain an entry at PrevLogIndex...
	if args.PrevLogIndex >= len(rf.log) {
		reply.ConflictIndex = len(rf.log)
		return
	}
	//2. or if it does not match PrevLogTerm also reply false
	if rf.log[args.PrevLogIndex].Term != args.PrevLogTerm {
		reply.ConflictTerm = rf.log[args.PrevLogIndex].Term
		conflictingTerm := rf.log[args.PrevLogIndex].Term
		firstConflictIndex := args.PrevLogIndex
		for firstConflictIndex > 0 && rf.log[firstConflictIndex-1].Term == conflictingTerm {
			firstConflictIndex--
		}
		reply.ConflictIndex = firstConflictIndex
		return
	}
	//3. if an entry conflicts with term, delete all following entries
	insert := args.PrevLogIndex + 1
	i := 0

	//start from next index, scan through for each entry, and detect any conflicts
	for ; i < len(args.Entries); i++ {
		//ensure we haven't reached end of the log
		if insert+i >= len(rf.log) {
			//no more entries to conflict with, append rest of log
			break
		}

		//conflicting term, delete it and all log entries after it
		if rf.log[insert+i].Term != args.Entries[i].Term {
			rf.log = rf.log[0 : insert+i] //hoping this is [,) and not [,]
			break
		}
	}

	//4. append all entries not in log
	for ; i < len(args.Entries); i++ {
		rf.log = append(rf.log, args.Entries[i])
	}

	//5. update commit index
	lastNewEntry := args.PrevLogIndex + len(args.Entries)
	if args.LeaderCommit > rf.commitIndex {
		if args.LeaderCommit < lastNewEntry {
			rf.commitIndex = args.LeaderCommit
		} else {
			rf.commitIndex = lastNewEntry
		}
	}
	reply.Success = true
}

// Example RequestVote RPC handler.
func (rf *Raft) RequestVote(args *RequestVoteArgs, reply *RequestVoteReply) {
	// Your code here (3A, 3B).
	rf.mu.Lock()
	defer rf.mu.Unlock()
	//automatically reject vote if its stale
	if args.Term < rf.currentTerm {
		reply.Term = rf.currentTerm
		reply.VoteGranted = false
		return
	}
	//if term is greater then update state
	if args.Term > rf.currentTerm {
		rf.becomeFollower(args.Term)
	}
	//default response
	reply.Term = rf.currentTerm
	reply.VoteGranted = false
	//ensure candidate can actually vote and is up to date
	if (rf.votedFor == -1 || rf.votedFor == args.CandidateID) &&
		rf.candidateUpToDate(args.LastLogIndex, args.LastLogTerm) {
		//grant vote and reset timer
		rf.votedFor = args.CandidateID
		rf.resetElectionTimer()
		reply.VoteGranted = true
	}
}

// Example code to send a RequestVote RPC to a server.
// Server is the index of the target server in rf.peers[].
// Expects RPC arguments in args. Fills in *reply with RPC reply,
// so caller should pass &reply.
//
// The types of the args and reply passed to Call() must be
// the same as the types of the arguments declared in the
// handler function (including whether they are pointers).
//
// The labrpc package simulates a lossy network, in which servers
// may be unreachable, and in which requests and replies may be lost.
// Call() sends a request and waits for a reply. If a reply arrives
// within a timeout interval, Call() returns true; otherwise
// Call() returns false. Thus Call() may not return for a while.
// A false return can be caused by a dead server, a live server that
// can't be reached, a lost request, or a lost reply.
//
// Call() is guaranteed to return (perhaps after a delay) *except* if the
// handler function on the server side does not return.  Thus there
// is no need to implement your own timeouts around Call().
//
// Look at the comments in ../labrpc/labrpc.go for more details.
func (rf *Raft) sendRequestVote(server int, args *RequestVoteArgs, reply *RequestVoteReply) bool {
	ok := rf.peers[server].Call("Raft.RequestVote", args, reply)
	return ok
}
func (rf *Raft) sendAppendEntries(server int, args *AppendEntriesArgs, reply *AppendEntriesReply) bool {
	ok := rf.peers[server].Call("Raft.AppendEntries", args, reply)
	return ok
}

// The service using Raft (e.g. a k/v server) wants to start
// agreement on the next command to be appended to Raft's log. If this
// server isn't the leader, returns false. Otherwise start the
// agreement and return immediately. There is no guarantee that this
// command will ever be committed to the Raft log, since the leader
// may fail or lose an election. Even if the Raft instance has been killed,
// this function should return gracefully.
//
// The first return value is the index that the command will appear at
// if it's ever committed. The second return value is the current
// term. The third return value is true if this server believes it is
// the leader.
func (rf *Raft) Start(command interface{}) (int, int, bool) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	term := rf.currentTerm
	isLeader := rf.state == Leader
	if !isLeader || rf.killed() {
		return -1, term, false
	}
	rf.log = append(rf.log, LogEntry{Term: term, Command: command})
	index := len(rf.log) - 1
	rf.matchIndex[rf.me] = index
	rf.nextIndex[rf.me] = index + 1

	return index, term, isLeader
}

// The tester doesn't halt goroutines created by Raft after each test,
// but it does call the Kill() method. Your code can use killed() to
// check whether Kill() has been called. The use of atomic avoids the
// need for a lock.
//
// The issue is that long-running goroutines use memory and may chew
// up CPU time, perhaps causing later tests to fail and generating
// confusing debug output. Any goroutine with a long-running loop
// should call killed() to check whether it should stop.
func (rf *Raft) Kill() {
	atomic.StoreInt32(&rf.dead, 1)
	// Your code here, if desired.
}

func (rf *Raft) killed() bool {
	z := atomic.LoadInt32(&rf.dead)
	return z == 1
}

// The ticker go routine starts a new election if this peer hasn't received
// heartsbeats recently.
func (rf *Raft) ticker() {
	for rf.killed() == false {
		time.Sleep(10 * time.Millisecond) //possibly fix

		rf.mu.Lock()
		if rf.state != Leader && time.Since(rf.electionResetTime) >= rf.electionTimeout {
			rf.electionResetTime = time.Now()
			rf.mu.Unlock()
			go rf.beginElection()
		} else {
			rf.mu.Unlock()
		}

	}
}
func (rf *Raft) heartbeatTicker() {
	for rf.killed() == false {
		time.Sleep(100 * time.Millisecond)

		rf.mu.Lock()
		triggerHeartbeat := rf.state == Leader
		rf.mu.Unlock()
		if triggerHeartbeat {
			go rf.heartbeat()
		}
	}
}

// SEND HEARTBEATS TO ALL Peers
func (rf *Raft) heartbeat() {
	rf.mu.Lock()
	if rf.state != Leader {
		rf.mu.Unlock()
		return
	}
	term := rf.currentTerm
	rf.mu.Unlock()

	for i := range rf.peers {
		if i == rf.me {
			//dont send heartbeat to self
			continue
		}
		go rf.sendHeartbeat(i, term)
	}
}

func (rf *Raft) sendHeartbeat(server int, term int) {
	rf.mu.Lock()
	//stop if not leader anymore or term is stale
	if rf.state != Leader || rf.currentTerm != term {
		rf.mu.Unlock()
		return
	}

	prevIndex := rf.nextIndex[server] - 1
	//Implement error checking if this fails
	prevTerm := rf.log[prevIndex].Term

	args := &AppendEntriesArgs{
		Term:         term,
		LeaderId:     rf.me,
		PrevLogIndex: prevIndex,
		PrevLogTerm:  prevTerm,
		Entries:      []LogEntry{},
		LeaderCommit: rf.commitIndex,
	}
	rf.mu.Unlock()
	reply := &AppendEntriesReply{}
	ok := rf.sendAppendEntries(server, args, reply)
	if !ok {
		//heartbeat dropped
		return
	}

	rf.mu.Lock()
	defer rf.mu.Unlock()
	//check if term is higher
	if reply.Term > rf.currentTerm {
		rf.becomeFollower(reply.Term)
	}
	//drop old replies
	if reply.Term < rf.currentTerm {
		return
	}
	//drop request if my request is stale or if im not the leader
	if rf.state != Leader || rf.currentTerm != term {
		return
	}

	if reply.Success {
		rf.nextIndex[server] = prevIndex + 1
		rf.updateCommitIndex()
	} else {
		//possible error checking
		//TODO: implement optimizations
		if rf.nextIndex[server] > 1 {
			rf.nextIndex[server]--
		}
	}
}
func (rf *Raft) prepareElection() (int, *RequestVoteArgs) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	rf.currentTerm++
	rf.state = Candidate
	rf.votedFor = rf.me
	rf.resetElectionTimer()
	lastIndex, lastTerm := rf.lastLogIndexAndTerm()
	term := rf.currentTerm

	return term, &RequestVoteArgs{
		Term:         term,
		CandidateID:  rf.me,
		LastLogIndex: lastIndex,
		LastLogTerm:  lastTerm,
	}
}

func (rf *Raft) beginElection() {
	termStarted, args := rf.prepareElection()

	//initialize votes channel
	replyCh := make(chan *RequestVoteReply, len(rf.peers)-1)

	//spin up vote requests
	for i := range rf.peers {
		//simplify logic, skip if sending vote to self
		if i == rf.me {
			continue
		}
		go func(server int) {
			reply := &RequestVoteReply{}
			ok := rf.sendRequestVote(server, args, reply)
			if !ok {
				replyCh <- nil
				return
			}
			replyCh <- reply
		}(i)

	}
	//collect results
	votes := 1
	for i := 0; i < len(rf.peers)-1; i++ {
		res := <-replyCh
		//auto skip failed requests
		if res == nil {
			continue
		}
		rf.mu.Lock()
		//if current term is stale, end election and step down
		if res.Term > rf.currentTerm {
			rf.becomeFollower(res.Term)
			rf.mu.Unlock()
			return
		}
		//if election is stale or leader has been found, end election
		if rf.currentTerm != termStarted || rf.state != Candidate {
			rf.mu.Unlock()
			return
		}

		if res.VoteGranted {
			votes++
			//become leader and win election if enough votes
			if votes > len(rf.peers)/2 {
				rf.becomeLeader()
				rf.mu.Unlock()
				rf.heartbeat()
				return
			}
		}
		rf.mu.Unlock()
	}
}

func (rf *Raft) replicate() {
	//spin up a replicator per peer

	for i := range rf.peers {
		if i == rf.me {
			continue
		}
		go rf.appender(i, rf.currentTerm)
	}
}
func (rf *Raft) appender(server int, term int) {
	for rf.killed() == false {
		rf.mu.Lock()
		if rf.state != Leader || rf.currentTerm != term {
			rf.mu.Unlock()
			return
		}

		hasEntries := (rf.lastLogIndex() >= rf.nextIndex[server])
		rf.mu.Unlock()
		if hasEntries {
			rf.sendEntries(server, term)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func (rf *Raft) sendEntries(server int, term int) {
	rf.mu.Lock()
	if rf.state != Leader || rf.currentTerm != term {
		rf.mu.Unlock()
		return
	}
	next := rf.nextIndex[server]
	prevIndex := next - 1
	entries := make([]LogEntry, len(rf.log[next:]))
	copy(entries, rf.log[next:])

	args := &AppendEntriesArgs{
		Term:         rf.currentTerm,
		LeaderId:     rf.me,
		PrevLogIndex: prevIndex,
		PrevLogTerm:  rf.log[prevIndex].Term,
		Entries:      entries,
		LeaderCommit: rf.commitIndex,
	}
	rf.mu.Unlock()
	reply := &AppendEntriesReply{}
	ok := rf.sendAppendEntries(server, args, reply)
	if !ok {
		return
	}

	rf.mu.Lock()
	defer rf.mu.Unlock()
	//check if term is higher
	if reply.Term > rf.currentTerm {
		rf.becomeFollower(reply.Term)
	}
	//drop old replies
	if reply.Term < rf.currentTerm {
		return
	}
	//drop request if my request is stale or if im not the leader
	if rf.state != Leader || rf.currentTerm != term {
		return
	}

	if reply.Success {
		match := prevIndex + len(args.Entries)
		rf.matchIndex[server] = match
		rf.nextIndex[server] = match + 1
		rf.updateCommitIndex()
	} else {
		//possible error checking
		//TODO: implement optimizations
		rf.nextIndex[server] = reply.ConflictIndex

	}
}
func (rf *Raft) updateCommitIndex() {
	if rf.state != Leader {
		return
	}
	for N := rf.lastLogIndex(); N > rf.commitIndex; N-- {
		//make sure that N is current term
		if rf.log[N].Term != rf.currentTerm {
			continue
		}
		count := 1 //including leader
		for i := range rf.peers {
			if i == rf.me {
				continue
			}
			if rf.matchIndex[i] >= N {
				count++
			}
		}
		if count > len(rf.peers)/2 {
			rf.commitIndex = N
			break
		}
	}
}
func (rf *Raft) applier() {
	for !rf.killed() {
		rf.mu.Lock()
		for rf.lastApplied < rf.commitIndex {
			rf.lastApplied++
			msg := ApplyMsg{
				CommandValid: true,
				Command:      rf.log[rf.lastApplied].Command,
				CommandIndex: rf.lastApplied,
			}
			rf.mu.Unlock() // sending over channel must not lock
			rf.applyCh <- msg
			rf.mu.Lock()
		}
		rf.mu.Unlock()
		time.Sleep(10 * time.Millisecond)
	}
}

// HELPER FUNCTIONS: Ensure that caller must hold lock before calling
func (rf *Raft) randomElectionTimeout() time.Duration {
	return time.Duration(300+rand.Intn(200)) * time.Millisecond
}

func (rf *Raft) resetElectionTimer() {
	rf.electionTimeout = rf.randomElectionTimeout()
	rf.electionResetTime = time.Now()
}
func (rf *Raft) becomeFollower(term int) {
	rf.state = Follower
	rf.currentTerm = term
	rf.votedFor = -1
	//possibly reset timer
}
func (rf *Raft) becomeLeader() {
	rf.state = Leader

	lastIndex := rf.lastLogIndex()
	rf.nextIndex = make([]int, len(rf.peers))
	rf.matchIndex = make([]int, len(rf.peers))
	for i := range rf.peers {
		rf.nextIndex[i] = lastIndex + 1
		rf.matchIndex[i] = 0
	}
	rf.matchIndex[rf.me] = lastIndex
	rf.nextIndex[rf.me] = lastIndex + 1
	go rf.replicate()
}
func (rf *Raft) lastLogIndex() int {
	return len(rf.log) - 1
}
func (rf *Raft) lastLogTerm() int {
	return rf.log[rf.lastLogIndex()].Term
}
func (rf *Raft) lastLogIndexAndTerm() (int, int) {
	lastIndex := len(rf.log) - 1
	if lastIndex == 0 {
		return lastIndex, 0
	}
	return lastIndex, rf.log[lastIndex].Term
}
func (rf *Raft) candidateUpToDate(lastLogIndex int, lastLogTerm int) bool {
	myIndex, myTerm := rf.lastLogIndexAndTerm()
	if lastLogTerm != myTerm {
		return lastLogTerm > myTerm
	}
	return lastLogIndex >= myIndex
}

// The service or tester wants to create a Raft server. The ports
// of all the Raft servers (including this one) are in peers[]. This
// server's port is peers[me]. All the servers' peers[] arrays
// have the same order. applyCh is a channel on which the
// tester or service expects Raft to send ApplyMsg messages.
// Make() must return quickly, so it should start goroutines
// for any long-running work.
func Make(peers []*labrpc.ClientEnd, me int, applyCh chan ApplyMsg) *Raft {
	rf := &Raft{}
	rf.peers = peers
	rf.me = me
	rf.state = Follower
	// Your initialization code here (3A, 3B).
	rf.currentTerm = 0
	rf.votedFor = -1
	rf.electionTimeout = rf.randomElectionTimeout()
	rf.electionResetTime = time.Now()
	rf.log = []LogEntry{{Term: 0, Command: nil}} //dummy entry for index to start at 1
	rf.commitIndex = 0
	rf.lastApplied = 0
	// start ticker goroutine to start elections.
	rf.applyCh = applyCh
	go rf.applier()
	go rf.ticker()
	go rf.heartbeatTicker()
	return rf
}
