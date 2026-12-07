package repair

import (
	"sync"

	"github.com/sirrobot01/decypharr/pkg/storage"
)

// reacquireBudget bounds how many Arr reacquisitions one repair run queues,
// so a provider-side mass loss cannot turn into a re-search storm against the
// indexers and the debrid account. A limit of 0 or less means no cap.
type reacquireBudget struct {
	mu    sync.Mutex
	limit int
	used  int
}

// take reserves one reacquisition. It reports false once the run has used
// its whole budget.
func (b *reacquireBudget) take() bool {
	if b == nil || b.limit <= 0 {
		return true
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.used >= b.limit {
		return false
	}
	b.used++
	return true
}

// release returns a reservation whose reacquisition was not queued, so a
// failed attempt does not use up the budget.
func (b *reacquireBudget) release() {
	if b == nil || b.limit <= 0 {
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.used > 0 {
		b.used--
	}
}

// budgetFor returns the run's budget, created from the current config the
// first time the run asks for it.
func (r *Service) budgetFor(run *storage.RepairRun) *reacquireBudget {
	if run == nil || r.budgets == nil {
		return nil
	}
	budget, _ := r.budgets.LoadOrCompute(run.ID, func() (*reacquireBudget, bool) {
		return &reacquireBudget{limit: r.cfg().MaxReacquisitionsPerRun}, false
	})
	return budget
}

func (r *Service) dropBudget(run *storage.RepairRun) {
	if run == nil || r.budgets == nil {
		return
	}
	r.budgets.Delete(run.ID)
}
