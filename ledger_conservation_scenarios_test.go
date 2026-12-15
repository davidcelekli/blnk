package blnk

import (
	"context"
	"fmt"
	"math/big"
	"math/rand"
	"testing"

	"github.com/lib/pq"
	"github.com/stretchr/testify/require"

	"github.com/blnkfinance/blnk/database"
	"github.com/blnkfinance/blnk/model"
)

// These tests drive the engine (not only the model) through sequences of
// record, split, hold, partial commit, void and refund against Postgres, and
// compare every stored balance with a number worked out by hand.

// scenario is a closed set of balances. All amounts are USD cents.
type scenario struct {
	t     *testing.T
	b     *Blnk
	ds    database.IDataSource
	names []string
	ids   map[string]string // name -> balance id
}

func newScenario(t *testing.T, names ...string) *scenario {
	t.Helper()
	b, ds := newCoreTestBlnk(t)
	s := &scenario{t: t, b: b, ds: ds, names: names, ids: map[string]string{}}
	for _, name := range names {
		balance, err := ds.CreateBalance(model.Balance{Currency: "USD", LedgerID: GeneralLedgerID})
		require.NoError(t, err)
		s.ids[name] = balance.BalanceID
	}
	return s
}

// cells is one balance written as the four totals the ledger stores.
type cells struct{ credit, debit, heldIn, heldOut int64 }

func (s *scenario) stored() map[string]cells {
	s.t.Helper()
	out := map[string]cells{}
	for _, name := range s.names {
		balance, err := s.ds.GetBalanceByIDLite(s.ids[name])
		require.NoError(s.t, err)
		out[name] = cells{
			credit: balance.CreditBalance.Int64(), debit: balance.DebitBalance.Int64(),
			heldIn: balance.InflightCreditBalance.Int64(), heldOut: balance.InflightDebitBalance.Int64(),
		}
		require.Equal(s.t, out[name].credit-out[name].debit, balance.Balance.Int64(), "%s: balance = credits - debits", name)
		require.Equal(s.t, out[name].heldIn-out[name].heldOut, balance.InflightBalance.Int64(), "%s: inflight = held in - held out", name)
	}
	return out
}

// conservation returns what is wrong with a set of balances, or nil.
func conservation(all map[string]cells) error {
	var sum cells
	for name, c := range all {
		if c.credit < 0 || c.debit < 0 || c.heldIn < 0 || c.heldOut < 0 {
			return fmt.Errorf("%s has a negative total: %+v", name, c)
		}
		sum.credit += c.credit
		sum.debit += c.debit
		sum.heldIn += c.heldIn
		sum.heldOut += c.heldOut
	}
	if sum.credit != sum.debit {
		return fmt.Errorf("credits %d != debits %d", sum.credit, sum.debit)
	}
	if sum.heldIn != sum.heldOut {
		return fmt.Errorf("held in %d != held out %d", sum.heldIn, sum.heldOut)
	}
	return nil
}

// movement is one blnk.transactions row between two balances of a scenario.
type movement struct {
	id, parent, source, destination, status string
	cents                                   int64
}

// replay rebuilds the four totals of every balance from the transaction rows
// alone. An INFLIGHT row holds its amount until APPLIED and VOID children
// release it.
func replay(rows []movement) map[string]cells {
	out := map[string]cells{}
	hold := map[string]bool{}
	for _, r := range rows {
		hold[r.id] = r.status == StatusInflight
	}
	move := func(r movement, applied, held int64) {
		from := out[r.source]
		from.debit += applied
		from.heldOut += held
		out[r.source] = from
		to := out[r.destination]
		to.credit += applied
		to.heldIn += held
		out[r.destination] = to
	}
	for _, r := range rows {
		switch r.status {
		case StatusInflight:
			move(r, 0, r.cents)
		case StatusApplied:
			move(r, r.cents, 0)
		}
		if hold[r.parent] && (r.status == StatusApplied || r.status == StatusVoid) {
			move(r, 0, -r.cents)
		}
	}
	return out
}

func (s *scenario) rows() []movement {
	s.t.Helper()
	names := map[string]string{}
	var ids []string
	for name, id := range s.ids {
		names[id] = name
		ids = append(ids, id)
	}
	rows, err := s.ds.(*database.Datasource).Conn.QueryContext(context.Background(), `
		SELECT transaction_id, COALESCE(parent_transaction, ''), source, destination, status, precise_amount
		FROM blnk.transactions WHERE source = ANY($1) AND destination = ANY($1)`, pq.Array(ids))
	require.NoError(s.t, err)
	defer func() { _ = rows.Close() }()
	var out []movement
	for rows.Next() {
		var r movement
		require.NoError(s.t, rows.Scan(&r.id, &r.parent, &r.source, &r.destination, &r.status, &r.cents))
		r.source, r.destination = names[r.source], names[r.destination]
		out = append(out, r)
	}
	require.NoError(s.t, rows.Err())
	return out
}

// expect compares the stored balances with want, and checks that they
// conserve money and agree with the transaction history.
func (s *scenario) expect(step string, want map[string]cells) {
	s.t.Helper()
	require.NoError(s.t, conservation(want), "the hand-worked row for %q must itself balance", step)
	got := s.stored()
	require.Equal(s.t, want, got, step)
	require.NoError(s.t, conservation(got), step)
	replayed := replay(s.rows())
	for _, name := range s.names {
		require.Equal(s.t, got[name], replayed[name], "%s: %s must equal the sum of its transactions", step, name)
	}
}

func (s *scenario) record(txn *model.Transaction) (*model.Transaction, error) {
	txn.Reference = model.GenerateUUIDWithSuffix("scenario")
	txn.Currency, txn.Precision, txn.SkipQueue = "USD", 100, true
	return s.b.QueueTransaction(context.Background(), txn)
}

func (s *scenario) dist(name, share string) model.Distribution {
	return model.Distribution{Identifier: s.ids[name], Distribution: share}
}

func (s *scenario) fund(name string, amount float64) {
	s.t.Helper()
	_, err := s.record(&model.Transaction{Source: s.ids["world"], Destination: s.ids[name], Amount: amount, AllowOverdraft: true})
	require.NoError(s.t, err)
}

func TestLedgerScenario_HandWorkedSplitHoldCommitVoidRefund(t *testing.T) {
	ctx := context.Background()
	s := newScenario(t, "world", "s1", "s2", "a", "b", "c")

	s.fund("s1", 100)
	s.fund("s2", 50)
	want := map[string]cells{
		"world": {debit: 15000}, "s1": {credit: 10000}, "s2": {credit: 5000}, "a": {}, "b": {}, "c": {},
	}
	s.expect("funded", want)

	// 10.01 = 3.00 fixed + 33.33% + left. 33.33% of 1001 is 333.6333 and left
	// is 367.3667, so the odd cent goes to the larger fraction, b.
	payment, err := s.record(&model.Transaction{
		Source: s.ids["s1"], Amount: 10.01,
		Destinations: []model.Distribution{s.dist("a", "3"), s.dist("b", "33.33%"), s.dist("c", "left")},
	})
	require.NoError(t, err)
	want["s1"] = cells{credit: 10000, debit: 1001}
	want["a"], want["b"], want["c"] = cells{credit: 300}, cells{credit: 334}, cells{credit: 367}
	s.expect("split payment", want)

	// Two more holds of 10.00 stay open between the same balances until the
	// end. Their reserved money would cover a commit that the hold under test
	// must refuse, so the refusals below cannot come from the balance alone.
	var others []*model.Transaction
	for _, name := range []string{"s1", "s2"} {
		other, err := s.record(&model.Transaction{Source: s.ids[name], Destination: s.ids["a"], Amount: 10, Inflight: true})
		require.NoError(t, err)
		others = append(others, other)
	}
	want["s1"] = cells{credit: 10000, debit: 1001, heldOut: 1000}
	want["s2"] = cells{credit: 5000, heldOut: 1000}
	want["a"] = cells{credit: 300, heldIn: 2000}
	s.expect("two unrelated holds", want)

	// 33.33 held half and half: 16.67 from s1 (first in caller order), 16.66 from s2.
	hold, err := s.record(&model.Transaction{
		Sources: []model.Distribution{s.dist("s1", "50%"), s.dist("s2", "50%")}, Destination: s.ids["a"],
		Amount: 33.33, Inflight: true,
	})
	require.NoError(t, err)
	legS1 := hold.Sources[0].TransactionID
	want["s1"] = cells{credit: 10000, debit: 1001, heldOut: 2667}
	want["s2"] = cells{credit: 5000, heldOut: 2666}
	want["a"] = cells{credit: 300, heldIn: 5333}
	s.expect("split hold", want)

	// A commit on the parent applies the amount to every leg: 2 x 5.00.
	for _, step := range []string{"partial commit", "partial commit replayed"} {
		_, err = s.b.RunInflightActionByParent(ctx, hold.TransactionID, InflightActionCommit, big.NewInt(500), "commit-1")
		require.NoError(t, err)
		want["s1"] = cells{credit: 10000, debit: 1501, heldOut: 2167}
		want["s2"] = cells{credit: 5000, debit: 500, heldOut: 2166}
		want["a"] = cells{credit: 1300, heldIn: 4333}
		s.expect(step, want)
	}

	// s1 has 11.67 left on its leg. s2 can spend 50.00 - 5.00 - 11.66 - 10.00 = 23.34.
	refused := map[string]func() error{
		"commit one cent over the remainder": func() error {
			_, err := s.b.CommitInflightTransaction(ctx, legS1, big.NewInt(1168))
			return err
		},
		"commit a negative amount": func() error {
			_, err := s.b.CommitInflightTransaction(ctx, legS1, big.NewInt(-1))
			return err
		},
		"spend one cent of held money": func() error {
			_, err := s.record(&model.Transaction{Source: s.ids["s2"], Destination: s.ids["b"], Amount: 23.35})
			return err
		},
		"refund money that is only held": func() error {
			_, err := s.b.RefundTransaction(ctx, legS1, true)
			return err
		},
		"negative payment": func() error {
			_, err := s.record(&model.Transaction{Source: s.ids["s1"], Destination: s.ids["b"], Amount: -5, AllowOverdraft: true})
			return err
		},
		"split that adds up to one cent too much": func() error {
			_, err := s.record(&model.Transaction{Source: s.ids["s1"], Amount: 10,
				Destinations: []model.Distribution{s.dist("a", "5.01"), s.dist("b", "50%")}})
			return err
		},
	}
	for step, attempt := range refused {
		require.Error(t, attempt(), step)
		s.expect(step, want)
	}

	_, err = s.b.CommitInflightTransaction(ctx, legS1, big.NewInt(500))
	require.NoError(t, err)
	want["s1"] = cells{credit: 10000, debit: 2001, heldOut: 1667}
	want["a"] = cells{credit: 1800, heldIn: 3833}
	s.expect("commit 5.00 more on the s1 leg", want)

	// Both legs are still open: the void releases 6.67 to s1 and 11.66 to s2.
	_, err = s.b.RunInflightActionByParent(ctx, hold.TransactionID, InflightActionVoid, nil, "void-1")
	require.NoError(t, err)
	want["s1"] = cells{credit: 10000, debit: 2001, heldOut: 1000}
	want["s2"] = cells{credit: 5000, debit: 500, heldOut: 1000}
	want["a"] = cells{credit: 1800, heldIn: 2000}
	s.expect("void the rest", want)

	_, err = s.b.CommitInflightTransaction(ctx, hold.Sources[1].TransactionID, big.NewInt(1))
	require.Error(t, err, "a voided leg cannot be committed")
	s.expect("commit after void", want)

	_, err = s.record(&model.Transaction{Source: s.ids["b"], Destination: s.ids["c"], Amount: 3.34})
	require.NoError(t, err)
	want["b"], want["c"] = cells{credit: 334, debit: 334}, cells{credit: 701}
	s.expect("b spends all it received", want)

	// The refund takes 3.34 back from b although b has nothing left.
	refunds, err := s.b.ProcessRefundsInBatches(ctx, payment.TransactionID, RefundOptions{SkipQueue: true})
	require.NoError(t, err)
	require.Len(t, refunds, 3)
	want["s1"] = cells{credit: 11001, debit: 2001, heldOut: 1000}
	want["a"] = cells{credit: 1800, debit: 300, heldIn: 2000}
	want["b"], want["c"] = cells{credit: 334, debit: 668}, cells{credit: 701, debit: 367}
	s.expect("refund the split payment", want)

	// The s1 leg has two commits of 5.00 to reverse. Its void of 6.67 moved no
	// money, so refunding that part opens the hold again.
	refunds, err = s.b.ProcessRefundsInBatches(ctx, legS1, RefundOptions{SkipQueue: true})
	require.NoError(t, err)
	require.Len(t, refunds, 3)
	want["s1"] = cells{credit: 12001, debit: 2001, heldOut: 1667}
	want["a"] = cells{credit: 1800, debit: 1300, heldIn: 2667}
	s.expect("refund the s1 leg", want)

	for _, id := range []string{payment.TransactionID, legS1} {
		_, err = s.b.ProcessRefundsInBatches(ctx, id, RefundOptions{SkipQueue: true})
		require.Error(t, err, "a second refund has nothing left to reverse")
		s.expect("second refund", want)
	}

	for _, other := range others {
		_, err = s.b.CommitInflightTransaction(ctx, other.TransactionID, nil)
		require.NoError(t, err)
	}
	want["s1"] = cells{credit: 12001, debit: 3001, heldOut: 667}
	want["s2"] = cells{credit: 5000, debit: 1500}
	want["a"] = cells{credit: 3800, debit: 1300, heldIn: 667}
	s.expect("commit the two unrelated holds", want)
}

// TestLedgerScenario_RandomSequencesConserveMoney runs fixed-seed sequences and
// predicts every balance with plain integer arithmetic. The model package has
// the same idea for UpdateBalances; this one goes through the engine, so the
// split, settlement, refund and persistence code is included.
func TestLedgerScenario_RandomSequencesConserveMoney(t *testing.T) {
	seeds, steps := 3, 30
	if testing.Short() {
		seeds, steps = 1, 20
	}
	for seed := 1; seed <= seeds; seed++ {
		t.Run(fmt.Sprintf("seed %d", seed), func(t *testing.T) {
			runRandomSequence(t, rand.New(rand.NewSource(int64(seed))), steps)
		})
	}
}

func runRandomSequence(t *testing.T, rng *rand.Rand, steps int) {
	type payment struct {
		id, from, to string
		cents        int64
	}
	ctx := context.Background()
	people := []string{"p0", "p1", "p2"}
	s := newScenario(t, append([]string{"world"}, people...)...)
	want := map[string]cells{"world": {}, "p0": {}, "p1": {}, "p2": {}}
	add := func(name string, d cells) {
		c := want[name]
		want[name] = cells{c.credit + d.credit, c.debit + d.debit, c.heldIn + d.heldIn, c.heldOut + d.heldOut}
	}
	var holds, payments []*payment // holds[i].cents is what is left of the hold

	for step := 0; step < steps; step++ {
		order := rng.Perm(len(people))
		from, to, other := people[order[0]], people[order[1]], people[order[2]]
		cents := rng.Int63n(5000) + 2
		spendable := want[from].credit - want[from].debit - want[from].heldOut
		if spendable > 1 && rng.Intn(2) == 0 {
			cents = spendable + rng.Int63n(2) // everything, or one cent too much
		}
		op := rng.Intn(7)
		if step < 3 {
			op = 0
		}
		name := ""
		switch {
		case op == 0:
			name = fmt.Sprintf("fund %s with %d", to, cents)
			_, err := s.record(&model.Transaction{Source: s.ids["world"], Destination: s.ids[to], PreciseAmount: big.NewInt(cents), AllowOverdraft: true})
			require.NoError(t, err, name)
			add("world", cells{debit: cents})
			add(to, cells{credit: cents})

		case op == 1 || op == 2: // payment or hold, which may exceed the funds
			name = fmt.Sprintf("%s pays %s %d, hold=%t, spendable %d", from, to, cents, op == 2, spendable)
			txn, err := s.record(&model.Transaction{Source: s.ids[from], Destination: s.ids[to], PreciseAmount: big.NewInt(cents), Inflight: op == 2})
			if cents > spendable {
				require.Error(t, err, name)
				break
			}
			require.NoError(t, err, name)
			p := &payment{txn.TransactionID, from, to, cents}
			if op == 2 {
				add(from, cells{heldOut: cents})
				add(to, cells{heldIn: cents})
				holds = append(holds, p)
			} else {
				add(from, cells{debit: cents})
				add(to, cells{credit: cents})
				payments = append(payments, p)
			}

		case op == 3: // half rounded down goes to one recipient, the rest to the other
			if cents > spendable {
				continue
			}
			first := cents / 2
			name = fmt.Sprintf("%s splits %d into %d and the rest", from, cents, first)
			_, err := s.record(&model.Transaction{Source: s.ids[from], PreciseAmount: big.NewInt(cents), Destinations: []model.Distribution{
				{Identifier: s.ids[to], PreciseDistribution: fmt.Sprint(first)}, s.dist(other, "left"),
			}})
			require.NoError(t, err, name)
			add(from, cells{debit: cents})
			add(to, cells{credit: first})
			add(other, cells{credit: cents - first})

		case op == 4 && len(holds) > 0: // commit part, all, or one cent more than is left
			h := holds[rng.Intn(len(holds))]
			amount := rng.Int63n(h.cents+1) + 1
			if rng.Intn(2) == 0 {
				amount = h.cents + 1
			}
			name = fmt.Sprintf("commit %d of %d held", amount, h.cents)
			_, err := s.b.CommitInflightTransaction(ctx, h.id, big.NewInt(amount))
			if amount > h.cents {
				require.Error(t, err, name)
				break
			}
			require.NoError(t, err, name)
			h.cents -= amount
			add(h.from, cells{debit: amount, heldOut: -amount})
			add(h.to, cells{credit: amount, heldIn: -amount})

		case op == 5 && len(holds) > 0:
			h := holds[rng.Intn(len(holds))]
			name = fmt.Sprintf("void %d left on a hold", h.cents)
			_, err := s.b.VoidInflightTransaction(ctx, h.id)
			if h.cents == 0 {
				require.Error(t, err, name)
				break
			}
			require.NoError(t, err, name)
			add(h.from, cells{heldOut: -h.cents})
			add(h.to, cells{heldIn: -h.cents})
			h.cents = 0

		case op == 6 && len(payments) > 0: // a refund is allowed once, even without funds
			p := payments[rng.Intn(len(payments))]
			name = fmt.Sprintf("refund %d", p.cents)
			_, err := s.b.RefundTransaction(ctx, p.id, true)
			if p.cents == 0 {
				require.Error(t, err, name)
				break
			}
			require.NoError(t, err, name)
			add(p.to, cells{debit: p.cents})
			add(p.from, cells{credit: p.cents})
			p.cents = 0

		default:
			continue
		}
		s.expect(fmt.Sprintf("step %d: %s", step, name), want)
	}
}

// The checks above are only useful if they can fail.
func TestLedgerScenario_ChecksCanFail(t *testing.T) {
	balanced := func() map[string]cells {
		return map[string]cells{"a": {debit: 500, heldOut: 100}, "b": {credit: 500, heldIn: 100}}
	}
	require.NoError(t, conservation(balanced()))
	for name, broken := range map[string]cells{
		"one cent created":         {credit: 501, heldIn: 100},
		"one cent lost":            {credit: 499, heldIn: 100},
		"held on one side only":    {credit: 500},
		"negative total":           {credit: 500, debit: -1, heldIn: 100},
		"credited twice, not once": {credit: 1000, heldIn: 100},
	} {
		all := balanced()
		all["b"] = broken
		require.Error(t, conservation(all), name)
	}

	// Hold 10.00, commit 4.00, void 6.00.
	rows := []movement{
		{"hold", "", "a", "b", StatusInflight, 1000},
		{"commit", "hold", "a", "b", StatusApplied, 400},
		{"void", "hold", "a", "b", StatusVoid, 600},
	}
	settled := map[string]cells{"a": {debit: 400}, "b": {credit: 400}}
	require.Equal(t, settled, replay(rows))
	require.NotEqual(t, settled, replay(rows[:2]), "a missing void row must show up")
	require.NotEqual(t, settled, replay(append(rows, rows[1])), "a commit stored twice must show up")
}
