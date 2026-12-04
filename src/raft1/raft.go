package raft

// The file ../raftapi/raftapi.go defines the interface that raft must
// expose to servers (or the tester), but see comments below for each
// of these functions for more details.
//
// In addition,  Make() creates a new raft peer that implements the
// raft interface.

import (
	//	"bytes"
	"bytes"
	"math/rand"
	"sync"
	"time"

	//	"6.5840/labgob"
	"6.5840/labgob"
	"6.5840/labrpc"
	"6.5840/raftapi"
	tester "6.5840/tester1"
)

// A Go object implementing a single Raft peer.
type Raft struct {
	mu        sync.Mutex          // Lock to protect shared access to this peer's state
	peers     []*labrpc.ClientEnd // RPC end points of all peers
	persister *tester.Persister   // Object to hold this peer's persisted state
	me        int                 // this peer's index into peers[]

	// Your data here (3A, 3B, 3C).
	// Look at the paper's Figure 2 for a description of what
	// state a Raft server must maintain.

	// 3A
	log             []LogEntry
	currentTerm     int
	votedFor        int
	state           int
	lastContact     time.Time
	electionTimeout time.Duration

	// 3B
	commitIndex int
	lastApplied int

	nextIndex  []int
	matchIndex []int
	applyCh    chan raftapi.ApplyMsg
	applyCond  *sync.Cond

	// 每个 Follower 一个唤醒通道：Start() 追加日志或需要快速
	// 重试时立即唤醒对应的复制协程。
	trigger []chan struct{}
}

type LogEntry struct {
	Command interface{}
	Term    int
}

const (
	Follower = iota
	Candidate
	Leader
)

const (
	ElectionTimeoutMin = 300
	ElectionTimeoutMax = 500

	// 心跳间隔必须明显小于选举超时，否则 Follower 会误以为
	// Leader 失联而反复发起选举。
	HeartbeatInterval = 100 * time.Millisecond

	// 等待 AppendEntries 回包的最长时间。对端掉线时 labrpc 的
	// Call 会阻塞数秒，不能让复制循环跟着卡住。
	appendReplyTimeout = 200 * time.Millisecond
)

// return currentTerm and whether this server
// believes it is the leader.
func (rf *Raft) GetState() (int, bool) {

	var term int
	var isleader bool
	// Your code here (3A).
	// lock
	// 读取
	// unlock
	rf.mu.Lock()
	defer rf.mu.Unlock()
	term = rf.currentTerm
	isleader = rf.state == Leader
	return term, isleader
}

// save Raft's persistent state to stable storage,
// where it can later be retrieved after a crash and restart.
// see paper's Figure 2 for a description of what should be persistent.
// before you've implemented snapshots, you should pass nil as the
// second argument to persister.Save().
// after you've implemented snapshots, pass the current snapshot
// (or nil if there's not yet a snapshot).
func (rf *Raft) persist() {
	// Your code here (3C).
	w := new(bytes.Buffer)
	e := labgob.NewEncoder(w)
	e.Encode(rf.currentTerm)
	e.Encode(rf.votedFor)
	e.Encode(rf.log)
	raftstate := w.Bytes()
	rf.persister.Save(raftstate, nil)
}

// restore previously persisted state.
func (rf *Raft) readPersist(data []byte) {
	if data == nil || len(data) < 1 { // bootstrap without any state?
		return
	}
	// Your code here (3C).
	r := bytes.NewBuffer(data)
	d := labgob.NewDecoder(r)
	var currentTerm int
	var votedFor int
	var log []LogEntry // 替换为你项目中实际的日志条目类型

	if d.Decode(&currentTerm) != nil ||
		d.Decode(&votedFor) != nil ||
		d.Decode(&log) != nil {
		return
	}

	rf.currentTerm = currentTerm
	rf.votedFor = votedFor
	rf.log = log
}

// how many bytes in Raft's persisted log?
func (rf *Raft) PersistBytes() int {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	return rf.persister.RaftStateSize()
}

// the service says it has created a snapshot that has
// all info up to and including index. this means the
// service no longer needs the log through (and including)
// that index. Raft should now trim its log as much as possible.
func (rf *Raft) Snapshot(index int, snapshot []byte) {
	// Your code here (3D).

}

// example RequestVote RPC arguments structure.
// field names must start with capital letters!
type RequestVoteArgs struct {
	// Your data here (3A, 3B).
	// 3A
	Term         int
	CandidateId  int
	LastLogIndex int
	LastLogTerm  int
}

// 3B
type AppendEntriesArgs struct {
	Term         int
	LeaderId     int
	PrevLogIndex int
	PrevLogTerm  int
	Entries      []LogEntry
	LeaderCommit int
}

type AppendEntriesReply struct {
	Term    int
	Success bool

	// 快速回退：Follower 告诉 Leader 下一次可以从哪里重试，
	// 避免日志冲突时每次只把 nextIndex 减一。
	ConflictIndex int
	ConflictTerm  int
}

type appendResult struct {
	reply AppendEntriesReply
	ok    bool
}

// example RequestVote RPC reply structure.
// field names must start with capital letters!
type RequestVoteReply struct {
	// Your data here (3A).
	Term        int
	VoteGranted bool
}

// example RequestVote RPC handler.
func (rf *Raft) RequestVote(args *RequestVoteArgs, reply *RequestVoteReply) {
	// Your code here (3A, 3B).
	// 3A
	// 1. 加锁
	// 2. 如果 args.Term < currentTerm，拒绝投票
	// 3. 如果 args.Term > currentTerm：
	//      更新 currentTerm
	//      votedFor = -1
	//      state = Follower
	// 4. 判断是否已经投给其他 Candidate
	// 5. 比较双方日志新旧程度
	// 6. 如果满足条件：
	//      votedFor = args.CandidateId
	//      lastContact = time.Now()
	//      reply.VoteGranted = true
	// 7. 返回自己的 currentTerm
	rf.mu.Lock()
	defer rf.mu.Unlock()

	if args.Term < rf.currentTerm {
		reply.Term = rf.currentTerm
		reply.VoteGranted = false
		return
	}

	if args.Term > rf.currentTerm {
		rf.currentTerm = args.Term
		rf.votedFor = -1
		rf.state = Follower
		rf.persist()
	}

	if rf.votedFor != -1 && rf.votedFor != args.CandidateId {
		reply.Term = rf.currentTerm
		reply.VoteGranted = false
		return
	}

	// 统一 1-based：最后一条日志下标是 len(log)，对应 log[len-1]。
	lastLogIndex := len(rf.log)
	lastLogTerm := 0

	if lastLogIndex > 0 {
		lastLogTerm = rf.log[lastLogIndex-1].Term
	}

	upToDate := args.LastLogTerm > lastLogTerm ||
		(args.LastLogTerm == lastLogTerm &&
			args.LastLogIndex >= lastLogIndex)

	if !upToDate {
		reply.Term = rf.currentTerm
		reply.VoteGranted = false
		return
	}

	rf.votedFor = args.CandidateId
	rf.lastContact = time.Now()

	reply.Term = rf.currentTerm
	reply.VoteGranted = true
	rf.persist()
}

// 3A
func (rf *Raft) startElection() {
	// 1. 切换为 Candidate
	// 2. currentTerm++
	// 3. votedFor = me，给自己投票
	// 4. 重置选举计时器
	rf.mu.Lock()

	// 1. 开始新一轮选举
	rf.state = Candidate
	rf.currentTerm++
	rf.votedFor = rf.me

	rf.persist()

	rf.lastContact = time.Now()
	rf.electionTimeout = randomElectionTimeout()
	for i := range len(rf.peers) {
		rf.nextIndex[i] = len(rf.log) + 1
		rf.matchIndex[i] = 0
	}
	// Leader 自己拥有全部日志，推进 commitIndex 时要算上自己这一票。
	rf.matchIndex[rf.me] = len(rf.log)

	// 2. 构造投票请求。统一 1-based，LastLogIndex 就是 len(log)。
	args := RequestVoteArgs{
		Term:         rf.currentTerm,
		CandidateId:  rf.me,
		LastLogIndex: len(rf.log),
		LastLogTerm:  0,
	}

	if len(rf.log) > 0 {
		args.LastLogTerm = rf.log[len(rf.log)-1].Term
	}

	// 保存本轮选举的 term
	term := rf.currentTerm

	// 3. 给自己投一票
	votes := 1

	// 4. 计算多数派
	majority := len(rf.peers)/2 + 1

	// 单节点集群直接当选
	if votes >= majority {
		rf.state = Leader
		rf.startLeaderReplicationLocked()
		rf.mu.Unlock()
		return
	}

	rf.mu.Unlock()

	// 5. 并发向其他节点发送投票请求
	for peer := range rf.peers {
		if peer == rf.me {
			continue
		}

		go func(server int) {
			reply := RequestVoteReply{}

			ok := rf.sendRequestVote(server, &args, &reply)
			if !ok {
				return
			}

			rf.mu.Lock()
			defer rf.mu.Unlock()

			// 6. 如果已经不是本轮选举，忽略旧回复
			if rf.currentTerm != term || rf.state != Candidate {
				return
			}

			// 7. 发现更大的 term，退回 Follower
			if reply.Term > rf.currentTerm {
				rf.currentTerm = reply.Term
				rf.votedFor = -1
				rf.state = Follower
				rf.lastContact = time.Now()
				rf.persist()
				return
			}

			// 8. 统计选票
			if reply.VoteGranted {
				votes++

				// 9. 获得多数票，成为 Leader
				if votes >= majority {
					rf.state = Leader
					rf.startLeaderReplicationLocked()
				}
			}
		}(peer)
	}
}

// 3B

// startLeaderReplicationLocked 在持有 rf.mu 时调用。
// 成为 Leader 后为每个 Follower 启动一个复制协程。
func (rf *Raft) startLeaderReplicationLocked() {
	for peer := range rf.peers {
		if peer == rf.me {
			continue
		}
		go rf.leaderReplicate(peer, rf.currentTerm)
	}
}

// leaderReplicate 周期性驱动 replicateOne，让 Leader 持续发送心跳，
// 并在 Follower 落后/冲突时不断重试。
func (rf *Raft) leaderReplicate(peer int, term int) {
	ticker := time.NewTicker(HeartbeatInterval)
	defer ticker.Stop()

	for {
		rf.replicateOne(peer)

		rf.mu.Lock()
		if rf.state != Leader || rf.currentTerm != term {
			rf.mu.Unlock()
			return
		}
		rf.mu.Unlock()

		select {
		case <-ticker.C:
		case <-rf.trigger[peer]:
		}
	}
}

func (rf *Raft) replicateOne(peer int) {
	rf.mu.Lock()

	// 1. 确认自己仍然是 Leader
	if rf.state != Leader {
		rf.mu.Unlock()
		return
	}

	// 不向自己发送 RPC
	if peer == rf.me {
		rf.mu.Unlock()
		return
	}

	// 2. 根据 nextIndex 构造请求（1-based，合法范围 [1, len+1]）
	next := rf.nextIndex[peer]
	if next > len(rf.log)+1 {
		next = len(rf.log) + 1
	}
	if next < 1 {
		next = 1
	}
	prevLogIndex := next - 1

	prevLogTerm := 0
	if prevLogIndex > 0 {
		prevLogTerm = rf.log[prevLogIndex-1].Term
	}

	// 复制日志切片，避免解锁后被其他 goroutine 修改
	entries := append([]LogEntry(nil), rf.log[next-1:]...)

	args := AppendEntriesArgs{
		Term:         rf.currentTerm,
		LeaderId:     rf.me,
		PrevLogIndex: prevLogIndex,
		PrevLogTerm:  prevLogTerm,
		Entries:      entries,
		LeaderCommit: rf.commitIndex,
	}

	rf.mu.Unlock()

	// 3. 发送 RPC。放到 goroutine 里并最多等 appendReplyTimeout：
	//    Follower 掉线时 labrpc 的 Call 可能阻塞数秒，不能让心跳卡住。
	done := make(chan appendResult, 1)
	go func() {
		reply := AppendEntriesReply{}
		ok := rf.peers[peer].Call("Raft.AppendEntries", &args, &reply)
		done <- appendResult{reply: reply, ok: ok}
	}()

	var reply AppendEntriesReply
	select {
	case res := <-done:
		if !res.ok {
			return
		}
		reply = res.reply
	case <-time.After(appendReplyTimeout):
		return
	}

	// 下一步：处理 Follower 的回复

	rf.mu.Lock()
	defer rf.mu.Unlock()

	// 防止过期 RPC 回复影响当前状态
	if rf.state != Leader || rf.currentTerm != args.Term {
		return
	}

	// 发现更高任期
	if reply.Term > rf.currentTerm {
		rf.currentTerm = reply.Term
		rf.votedFor = -1
		rf.state = Follower
		rf.lastContact = time.Now()
		return
	}

	// 复制成功
	if reply.Success {
		match := args.PrevLogIndex + len(args.Entries)

		if match > rf.matchIndex[peer] {
			rf.matchIndex[peer] = match
		}

		rf.nextIndex[peer] = rf.matchIndex[peer] + 1

		// 推进提交索引
		rf.advanceCommitIndex()

		// 复制期间可能又追加了新日志，立即再发一轮
		if rf.nextIndex[peer] <= len(rf.log) {
			select {
			case rf.trigger[peer] <- struct{}{}:
			default:
			}
		}
	} else {
		// 利用 ConflictIndex 快速回退
		next := rf.nextIndex[peer]
		if reply.ConflictIndex > 0 {
			if reply.ConflictIndex < next {
				next = reply.ConflictIndex
			}
		} else if next > 1 {
			next--
		}
		if next < 1 {
			next = 1
		}
		rf.nextIndex[peer] = next

		// 冲突后立即重试
		select {
		case rf.trigger[peer] <- struct{}{}:
		default:
		}
	}

}

func (rf *Raft) AppendEntries(args *AppendEntriesArgs, reply *AppendEntriesReply) {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	// 1. 任期检查
	reply.Term = rf.currentTerm
	reply.Success = false
	reply.ConflictIndex = -1
	reply.ConflictTerm = -1

	if args.Term < rf.currentTerm {
		return
	}

	// 2. 如果 Leader 任期更大，更新自己的任期
	if args.Term > rf.currentTerm {
		rf.currentTerm = args.Term
		rf.votedFor = -1
		rf.persist()
	}

	// 收到相同或更高任期的合法 Leader 请求，退回 Follower
	rf.state = Follower

	// 重置选举计时
	rf.lastContact = time.Now()

	reply.Term = rf.currentTerm

	// 3. 检查 PrevLogIndex 和 PrevLogTerm
	// PrevLogIndex == 0 表示前面没有日志
	if args.PrevLogIndex > len(rf.log) {
		// Follower 日志太短，告诉 Leader 从自己的下一条开始
		reply.ConflictIndex = len(rf.log) + 1
		reply.ConflictTerm = -1
		return
	}

	if args.PrevLogIndex > 0 {
		if rf.log[args.PrevLogIndex-1].Term != args.PrevLogTerm {
			conflictTerm := rf.log[args.PrevLogIndex-1].Term
			conflictIndex := args.PrevLogIndex
			// 找到该冲突任期在本地最早出现的位置
			for conflictIndex > 1 &&
				rf.log[conflictIndex-2].Term == conflictTerm {
				conflictIndex--
			}
			reply.ConflictIndex = conflictIndex
			reply.ConflictTerm = conflictTerm
			return
		}
	}

	// 4. 删除冲突日志，追加新日志
	for i, entry := range args.Entries {
		index := args.PrevLogIndex + i + 1

		// 如果本地已经有这条日志
		if index <= len(rf.log) {
			// 任期不同，删除冲突日志及其之后的日志
			if rf.log[index-1].Term != entry.Term {
				rf.log = rf.log[:index-1]
				rf.log = append(rf.log, args.Entries[i:]...)
				rf.persist()
				break
			}
		} else {
			// 本地没有这条日志，直接追加剩余日志
			rf.log = append(rf.log, args.Entries[i:]...)
			rf.persist()
			break
		}
	}

	// 5. 更新 commitIndex 并唤醒 applier
	if args.LeaderCommit > rf.commitIndex {
		// 只提交本次 RPC 已经确认复制到 Follower 的部分
		lastNewIndex := args.PrevLogIndex + len(args.Entries)
		newCommit := min(args.LeaderCommit, lastNewIndex)
		if newCommit > len(rf.log) {
			newCommit = len(rf.log)
		}
		if newCommit > rf.commitIndex {
			rf.commitIndex = newCommit
			rf.applyCond.Broadcast()
		}
	}

	reply.Success = true

}

func (rf *Raft) advanceCommitIndex() {
	// 只有 Leader 能推进 commitIndex
	if rf.state != Leader {
		return
	}

	// 从最后一条日志向前寻找可提交的位置
	for n := len(rf.log); n > rf.commitIndex; n-- {

		// 只能通过多数派复制直接提交当前任期的日志
		if rf.log[n-1].Term != rf.currentTerm {
			continue
		}

		count := 0

		// 统计拥有第 n 条日志的节点数量
		for i := range rf.peers {
			if rf.matchIndex[i] >= n {
				count++
			}
		}

		// 达到多数派
		if count > len(rf.peers)/2 {
			rf.commitIndex = n
			// 唤醒 applier
			rf.applyCond.Broadcast()
			break
		}
	}
}

// expects RPC arguments in args.
// fills in *reply with RPC reply, so caller should
// pass &reply.
// the types of the args and reply passed to Call() must be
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
// look at the comments in ../labrpc/labrpc.go for more details.
//
// if you're having trouble getting RPC to work, check that you've
// capitalized all field names in structs passed over RPC, and
// that the caller passes the address of the reply struct with &, not
// the struct itself.
func (rf *Raft) sendRequestVote(server int, args *RequestVoteArgs, reply *RequestVoteReply) bool {
	ok := rf.peers[server].Call("Raft.RequestVote", args, reply)
	return ok
}

// the service using Raft (e.g. a k/v server) wants to start
// agreement on the next command to be appended to Raft's log. if this
// server isn't the leader, returns false. otherwise start the
// agreement and return immediately. there is no guarantee that this
// command will ever be committed to the Raft log, since the leader
// may fail or lose an election.
//
// the first return value is the index that the command will appear at
// if it's ever committed. the second return value is the current
// term. the third return value is true if this server believes it is
// the leader.
func (rf *Raft) Start(command interface{}) (int, int, bool) {
	index := -1
	term := -1
	isLeader := true

	// Your code here (3B).
	rf.mu.Lock()

	// 1. 判断是否是 Leader
	if rf.state != Leader {
		term := rf.currentTerm
		rf.persist()
		rf.mu.Unlock()
		return -1, term, false
	}

	// 2. 追加日志
	term = rf.currentTerm
	rf.log = append(rf.log, LogEntry{
		Command: command,
		Term:    term,
	})
	rf.persist()

	// 3. 获取新日志索引
	index = len(rf.log)

	// 4. 更新自己的复制进度
	rf.matchIndex[rf.me] = index
	rf.nextIndex[rf.me] = index + 1

	// 5. 单节点集群：自己就是多数派，立即提交
	if len(rf.peers) == 1 {
		rf.advanceCommitIndex()
		rf.mu.Unlock()
		return index, term, true
	}

	// 6. 释放锁并唤醒复制协程
	rf.mu.Unlock()

	for peer := range rf.peers {
		if peer != rf.me {
			select {
			case rf.trigger[peer] <- struct{}{}:
			default:
			}
		}
	}

	return index, term, isLeader
}

func (rf *Raft) applier() {
	for {
		rf.mu.Lock()

		for rf.lastApplied >= rf.commitIndex {
			rf.applyCond.Wait()
		}

		rf.lastApplied++

		index := rf.lastApplied
		entry := rf.log[index-1]

		msg := raftapi.ApplyMsg{
			CommandValid: true,
			Command:      entry.Command,
			CommandIndex: index,
		}

		rf.mu.Unlock()

		rf.applyCh <- msg
	}
}

func randomElectionTimeout() time.Duration {
	ms := 300 + rand.Intn(200)
	return time.Duration(ms) * time.Millisecond
}

func (rf *Raft) ticker() {
	for true {

		// Your code here (3A)
		rf.mu.Lock()

		shouldStartElection := rf.state != Leader &&
			time.Since(rf.lastContact) > rf.electionTimeout

		rf.mu.Unlock()

		if shouldStartElection {
			rf.startElection()
		}

		// Check if a leader election should be started.

		// pause for a random amount of time between 50 and 350
		// milliseconds.
		ms := 50 + (rand.Int63() % 300)
		time.Sleep(time.Duration(ms) * time.Millisecond)
	}
}

// the service or tester wants to create a Raft server. the ports
// of all the Raft servers (including this one) are in peers[]. this
// server's port is peers[me]. all the servers' peers[] arrays
// have the same order. persister is a place for this server to
// save its persistent state, and also initially holds the most
// recent saved state, if any. applyCh is a channel on which the
// tester or service expects Raft to send ApplyMsg messages.
// Make() must return quickly, so it should start goroutines
// for any long-running work.
func Make(peers []*labrpc.ClientEnd, me int,
	persister *tester.Persister, applyCh chan raftapi.ApplyMsg) raftapi.Raft {
	rf := &Raft{}
	rf.peers = peers
	rf.persister = persister
	rf.me = me

	// Your initialization code here (3A, 3B, 3C).
	// 3A
	rf.currentTerm = 0
	rf.votedFor = -1
	rf.state = Follower
	rf.lastContact = time.Now()
	rf.electionTimeout = randomElectionTimeout()

	rf.commitIndex = 0
	rf.lastApplied = 0

	rf.nextIndex = make([]int, len(peers))
	rf.matchIndex = make([]int, len(peers))

	rf.applyCh = applyCh

	rf.applyCond = sync.NewCond(&rf.mu)

	rf.trigger = make([]chan struct{}, len(peers))
	for i := range rf.trigger {
		rf.trigger[i] = make(chan struct{}, 1)
	}

	go rf.applier()

	// initialize from state persisted before a crash
	rf.readPersist(persister.ReadRaftState())

	// start ticker goroutine to start elections
	go rf.ticker()

	return rf
}
