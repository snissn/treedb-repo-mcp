package ingest

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"
)

const (
	defaultGitLocalTimeout = 30 * time.Second
	defaultGitFetchTimeout = 60 * time.Second
)

// GitPullResult reports the outcome of a safe fast-forward poll against a git remote.
type GitPullResult struct {
	Remote       string `json:"remote,omitempty"`
	Branch       string `json:"branch,omitempty"`
	RemoteBranch string `json:"remote_branch,omitempty"`
	OldHeadSHA   string `json:"old_head_sha,omitempty"`
	NewHeadSHA   string `json:"new_head_sha,omitempty"`
	Updated      bool   `json:"updated"`
	Skipped      string `json:"skipped,omitempty"`
	Reason       string `json:"reason,omitempty"`
}

// GitFetchPlan holds the lock-free precheck and fetch result before applying a
// local fast-forward merge under the daemon's sync lock.
type GitFetchPlan struct {
	Remote       string
	Branch       string
	RemoteBranch string
	OldHeadSHA   string
	TargetSHA    string
	NeedsMerge   bool
	Skipped      string
	Reason       string
}

// FetchRepoForFastForward validates that repoDir is a clean checkout on the
// expected branch with a valid remote target and fetches remote updates without
// mutating the working tree. Safe to call without holding the daemon's sync lock.
func FetchRepoForFastForward(ctx context.Context, repoDir, remote, branch string) (GitFetchPlan, error) {
	remote = strings.TrimSpace(remote)
	branch = strings.TrimSpace(branch)
	if err := validateGitArg("remote", remote); err != nil {
		return GitFetchPlan{}, err
	}
	if err := validateGitArg("branch", branch); err != nil {
		return GitFetchPlan{}, err
	}

	state, err := inspectCleanMirrorState(ctx, repoDir, remote, branch)
	if err != nil {
		return GitFetchPlan{}, err
	}
	plan := GitFetchPlan{
		Remote:       state.remote,
		Branch:       state.branch,
		RemoteBranch: state.remoteBranch,
		OldHeadSHA:   state.headSHA,
		Skipped:      state.skipped,
		Reason:       state.reason,
	}
	if plan.Skipped != "" {
		return plan, nil
	}

	refspec := fmt.Sprintf("+refs/heads/%s:refs/remotes/%s/%s", state.remoteBranch, state.remote, state.remoteBranch)
	if _, err := runGit(ctx, defaultGitFetchTimeout, repoDir, "fetch", "--no-tags", "--quiet", state.remote, refspec); err != nil {
		return plan, fmt.Errorf("git fetch %s %s: %w", state.remote, state.remoteBranch, err)
	}

	targetRef := fmt.Sprintf("refs/remotes/%s/%s", state.remote, state.remoteBranch)
	targetSHA, err := runGit(ctx, defaultGitLocalTimeout, repoDir, "rev-parse", "--verify", targetRef)
	if err != nil {
		return plan, fmt.Errorf("resolve fetched ref %s: %w", targetRef, err)
	}
	plan.TargetSHA = strings.TrimSpace(targetSHA)
	plan.NeedsMerge = plan.TargetSHA != "" && plan.TargetSHA != state.headSHA
	return plan, nil
}

// ApplyRepoFastForward re-verifies mirror cleanliness and applies a fast-forward
// merge to plan.TargetSHA. Callers should hold the repo sync mutex so SyncRepo
// cannot observe a half-checked-out working tree.
func ApplyRepoFastForward(ctx context.Context, repoDir string, plan GitFetchPlan) (GitPullResult, error) {
	res := GitPullResult{
		Remote:       plan.Remote,
		Branch:       plan.Branch,
		RemoteBranch: plan.RemoteBranch,
		OldHeadSHA:   plan.OldHeadSHA,
		NewHeadSHA:   plan.OldHeadSHA,
		Skipped:      plan.Skipped,
		Reason:       plan.Reason,
	}
	if plan.Skipped != "" || !plan.NeedsMerge {
		return res, nil
	}

	state, err := inspectCleanMirrorState(ctx, repoDir, plan.Remote, plan.Branch)
	if err != nil {
		return res, err
	}
	res.OldHeadSHA = state.headSHA
	res.NewHeadSHA = state.headSHA
	if state.skipped != "" {
		res.Skipped = state.skipped
		res.Reason = state.reason
		return res, nil
	}
	if state.headSHA == plan.TargetSHA {
		return res, nil
	}

	if _, err := runGit(ctx, defaultGitLocalTimeout, repoDir, "merge", "--ff-only", "--quiet", plan.TargetSHA); err != nil {
		return res, fmt.Errorf("git merge --ff-only %s/%s (%s): %w", plan.Remote, plan.RemoteBranch, shortSHA(plan.TargetSHA), err)
	}

	newHead, err := runGit(ctx, defaultGitLocalTimeout, repoDir, "rev-parse", "HEAD")
	if err != nil {
		return res, fmt.Errorf("resolve HEAD after fast-forward: %w", err)
	}
	res.NewHeadSHA = strings.TrimSpace(newHead)
	res.Updated = res.NewHeadSHA != "" && res.NewHeadSHA != state.headSHA
	return res, nil
}

// PullRepoFastForward performs FetchRepoForFastForward followed by ApplyRepoFastForward.
func PullRepoFastForward(ctx context.Context, repoDir, remote, branch string) (GitPullResult, error) {
	plan, err := FetchRepoForFastForward(ctx, repoDir, remote, branch)
	if err != nil {
		return GitPullResult{
			Remote:       plan.Remote,
			Branch:       plan.Branch,
			RemoteBranch: plan.RemoteBranch,
			OldHeadSHA:   plan.OldHeadSHA,
			NewHeadSHA:   plan.OldHeadSHA,
		}, err
	}
	return ApplyRepoFastForward(ctx, repoDir, plan)
}

type mirrorState struct {
	remote       string
	branch       string
	remoteBranch string
	headSHA      string
	skipped      string
	reason       string
}

func inspectCleanMirrorState(ctx context.Context, repoDir, wantRemote, wantBranch string) (mirrorState, error) {
	gitDirRaw, err := runGit(ctx, defaultGitLocalTimeout, repoDir, "rev-parse", "--git-dir")
	if err != nil {
		if ctx.Err() != nil {
			return mirrorState{}, ctx.Err()
		}
		return mirrorState{
			skipped: "not_a_git_repo",
			reason:  "repository directory is not a git checkout",
		}, nil
	}
	gitDir := strings.TrimSpace(gitDirRaw)
	if !filepath.IsAbs(gitDir) {
		gitDir = filepath.Join(repoDir, gitDir)
	}
	for _, marker := range []string{"MERGE_HEAD", "REBASE_HEAD", "rebase-merge", "rebase-apply", "CHERRY_PICK_HEAD", "REVERT_HEAD", "BISECT_LOG"} {
		if _, statErr := os.Stat(filepath.Join(gitDir, marker)); statErr == nil {
			return mirrorState{
				skipped: "git_operation_in_progress",
				reason:  fmt.Sprintf("git state marker %s is present", marker),
			}, nil
		}
	}

	branchRaw, err := runGit(ctx, defaultGitLocalTimeout, repoDir, "symbolic-ref", "--quiet", "--short", "HEAD")
	if err != nil {
		if ctx.Err() != nil {
			return mirrorState{}, ctx.Err()
		}
		return mirrorState{
			skipped: "detached_head",
			reason:  "checkout is on a detached HEAD",
		}, nil
	}
	curBranch := strings.TrimSpace(branchRaw)
	headRaw, err := runGit(ctx, defaultGitLocalTimeout, repoDir, "rev-parse", "--verify", "HEAD")
	if err != nil {
		if ctx.Err() != nil {
			return mirrorState{}, ctx.Err()
		}
		return mirrorState{
			branch:  curBranch,
			skipped: "unborn_head",
			reason:  "repository has no commits yet",
		}, nil
	}
	headSHA := strings.TrimSpace(headRaw)

	if wantBranch != "" && curBranch != wantBranch {
		return mirrorState{
			branch:  curBranch,
			headSHA: headSHA,
			skipped: "branch_mismatch",
			reason:  fmt.Sprintf("checked out branch %q does not match configured --git-branch %q", curBranch, wantBranch),
		}, nil
	}

	// Resolve target remote & remote branch. When neither --git-remote nor
	// --git-branch was explicitly specified, require a configured upstream
	// tracking branch so unpushed local feature branches are safely skipped.
	resolvedRemote := wantRemote
	resolvedRemoteBranch := wantBranch
	upstreamRemote, upstreamBranch := detectBranchUpstream(ctx, repoDir, curBranch)
	if resolvedRemote == "" {
		resolvedRemote = upstreamRemote
	}
	if resolvedRemoteBranch == "" {
		resolvedRemoteBranch = upstreamBranch
	}
	if wantBranch != "" && resolvedRemote == "" {
		resolvedRemote = "origin"
	}
	if wantRemote != "" && resolvedRemoteBranch == "" {
		resolvedRemoteBranch = curBranch
	}
	if resolvedRemote == "" || resolvedRemoteBranch == "" {
		return mirrorState{
			branch:  curBranch,
			headSHA: headSHA,
			skipped: "no_upstream",
			reason:  fmt.Sprintf("branch %q has no upstream tracking ref (set upstream or pass --git-branch)", curBranch),
		}, nil
	}
	if err := validateGitArg("remote", resolvedRemote); err != nil {
		return mirrorState{}, err
	}
	if err := validateGitArg("branch", resolvedRemoteBranch); err != nil {
		return mirrorState{}, err
	}

	if _, err := runGit(ctx, defaultGitLocalTimeout, repoDir, "remote", "get-url", resolvedRemote); err != nil {
		if ctx.Err() != nil {
			return mirrorState{}, ctx.Err()
		}
		return mirrorState{
			remote:       resolvedRemote,
			branch:       curBranch,
			remoteBranch: resolvedRemoteBranch,
			headSHA:      headSHA,
			skipped:      "no_remote",
			reason:       fmt.Sprintf("git remote %q is not configured", resolvedRemote),
		}, nil
	}

	statusOut, err := runGit(ctx, defaultGitLocalTimeout, repoDir, "status", "--porcelain", "--untracked-files=normal")
	if err != nil {
		return mirrorState{}, fmt.Errorf("git status --porcelain: %w", err)
	}
	if strings.TrimSpace(statusOut) != "" {
		return mirrorState{
			remote:       resolvedRemote,
			branch:       curBranch,
			remoteBranch: resolvedRemoteBranch,
			headSHA:      headSHA,
			skipped:      "dirty_worktree",
			reason:       "working tree has uncommitted or untracked changes",
		}, nil
	}

	return mirrorState{
		remote:       resolvedRemote,
		branch:       curBranch,
		remoteBranch: resolvedRemoteBranch,
		headSHA:      headSHA,
	}, nil
}

func detectBranchUpstream(ctx context.Context, repoDir, branch string) (remote, remoteBranch string) {
	remOut, err := runGit(ctx, defaultGitLocalTimeout, repoDir, "config", "--get", "branch."+branch+".remote")
	if err != nil {
		return "", ""
	}
	mergeOut, err := runGit(ctx, defaultGitLocalTimeout, repoDir, "config", "--get", "branch."+branch+".merge")
	if err != nil {
		return "", ""
	}
	remote = strings.TrimSpace(remOut)
	mergeRef := strings.TrimSpace(mergeOut)
	if !strings.HasPrefix(mergeRef, "refs/heads/") {
		return "", ""
	}
	remoteBranch = strings.TrimPrefix(mergeRef, "refs/heads/")
	if remote == "" || remote == "." || remoteBranch == "" {
		return "", ""
	}
	return remote, remoteBranch
}

func validateGitArg(name, value string) error {
	if value == "" {
		return nil
	}
	if strings.HasPrefix(value, "-") {
		return fmt.Errorf("invalid git %s %q: must not start with '-'", name, value)
	}
	if strings.ContainsAny(value, " \t\r\n") {
		return fmt.Errorf("invalid git %s %q: must not contain whitespace", name, value)
	}
	return nil
}

func runGit(ctx context.Context, timeout time.Duration, repoDir string, args ...string) (string, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	runCtx := ctx
	var cancel context.CancelFunc
	if timeout > 0 {
		if deadline, ok := ctx.Deadline(); !ok || time.Until(deadline) > timeout {
			runCtx, cancel = context.WithTimeout(ctx, timeout)
			defer cancel()
		}
	}
	fullArgs := make([]string, 0, len(args)+2)
	fullArgs = append(fullArgs, "-C", repoDir)
	fullArgs = append(fullArgs, args...)
	cmd := exec.CommandContext(runCtx, "git", fullArgs...)
	cmd.Env = append(os.Environ(), "GIT_TERMINAL_PROMPT=0")
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	err := cmd.Run()
	if err != nil {
		if runCtx.Err() != nil && errors.Is(runCtx.Err(), context.DeadlineExceeded) {
			return "", fmt.Errorf("timed out after %s", timeout)
		}
		if ctx.Err() != nil {
			return "", ctx.Err()
		}
		msg := strings.TrimSpace(stderr.String())
		if msg == "" {
			msg = strings.TrimSpace(stdout.String())
		}
		if msg != "" {
			return "", fmt.Errorf("%w: %s", err, msg)
		}
		return "", err
	}
	return stdout.String(), nil
}

func shortSHA(sha string) string {
	if len(sha) > 10 {
		return sha[:10]
	}
	return sha
}
