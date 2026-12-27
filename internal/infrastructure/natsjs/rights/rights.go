package rights

import (
	"errors"
	"fmt"
	"slices"

	"github.com/samber/lo"

	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/checkpoint"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/lease"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/tokens"
)

const (
	IngesterName    = "ingester"
	ProcessorName   = "processor"
	AllName         = "all"
	ProvisionerName = "provisioner"
	TokensName      = "tokens"

	appAPIPrefix = tokens.IsolatedAPIPrefix
)

var ErrUnknownRole = errors.New("unknown role")

type User struct {
	Name           string
	PublishDeny    []string
	SubscribeAllow []string
	SubscribeDeny  []string
	APIPrefix      natsjs.APIPrefix
}

type denial struct {
	subjects []string
	guards   func(natsjs.ProbeScope) []natsjs.ProbeTarget
}

func Roles() []string {
	return []string{
		IngesterName,
		ProcessorName,
		AllName,
	}
}

type Duties struct {
	WritesJournal  bool
	HoldsPartition bool
}

func roleDuties() map[string]Duties {
	return map[string]Duties{
		IngesterName: {
			WritesJournal: true,
		},
		ProcessorName: {
			HoldsPartition: true,
		},
		AllName: {
			WritesJournal:  true,
			HoldsPartition: true,
		},
	}
}

func RoleDuties(name string) (Duties, error) {
	duties, found := roleDuties()[name]
	if !found {
		return Duties{}, unknownRole(name)
	}
	return duties, nil
}

func unknownRole(name string) error {
	return fmt.Errorf("%w %q", ErrUnknownRole, name)
}

func Users() []User {
	denials := roleDenials()
	return append(lo.Map(Roles(), func(name string, _ int) User {
		return appUser(name, denials[name])
	}), Provisioner(), TokensOwner())
}

func Lookup(name string) (User, bool) {
	users := Users()
	at := slices.IndexFunc(users, func(user User) bool {
		return user.Name == name
	})
	if at < 0 {
		return User{}, false
	}
	return users[at], true
}

func appUser(name string, denials []denial) User {
	return User{
		Name:           name,
		PublishDeny:    subjectsOf(denials),
		SubscribeAllow: natsjs.RoleSubAllow(name),
		SubscribeDeny:  natsjs.RoleSubDeny(appAPIPrefix),
		APIPrefix:      appAPIPrefix,
	}
}

func RoleGuards(name string) (func(natsjs.ProbeScope) []natsjs.ProbeTarget, error) {
	denials, found := roleDenials()[name]
	if !found {
		return nil, unknownRole(name)
	}
	return guardsOf(denials), nil
}

func Provisioner() User {
	return appUser(ProvisionerName, provisionerDenials())
}

func ProvisionerGuards(scope natsjs.ProbeScope) []natsjs.ProbeTarget {
	return guardsOf(provisionerDenials())(scope)
}

func TokensOwner() User {
	return User{
		Name:        TokensName,
		PublishDeny: subjectsOf(tokensDenials()),
		APIPrefix:   natsjs.LocalAPIPrefix,
	}
}

func TokensGuards(scope natsjs.ProbeScope) []natsjs.ProbeTarget {
	return guardsOf(tokensDenials())(scope)
}

func roleDenials() map[string][]denial {
	shared := []denial{
		tokenRoleDenial(),
		accountDenial(),
		inboxDenial(),
		paired(natsjs.StreamWriteDeny(), natsjs.StreamWriteGuards),
		destroyDenial(),
		monitorDenial(),
	}
	return map[string][]denial{
		IngesterName:  slices.Concat(shared, []denial{paired(natsjs.PublishOnlyDeny(), natsjs.PublishOnlyGuards)}),
		ProcessorName: shared,
		AllName:       shared,
	}
}

func provisionerDenials() []denial {
	return []denial{
		tokenRoleDenial(),
		accountDenial(),
		inboxDenial(),
		monitorDenial(),
	}
}

func tokensDenials() []denial {
	return []denial{
		paired(tokens.CommandDeny(), tokens.CommandGuards),
		accountDenial(),
		monitorDenial(),
	}
}

func tokenRoleDenial() denial {
	return paired(tokens.RoleDeny(), func(natsjs.ProbeScope) []natsjs.ProbeTarget {
		return tokens.BucketGuards(appAPIPrefix)
	})
}

func accountDenial() denial {
	return paired([]string{natsjs.LocalAPIPrefix.AnyAccount()}, tokens.AccountGuards)
}

func inboxDenial() denial {
	return paired([]string{natsjs.InboxDeny}, natsjs.InboxGuards)
}

func monitorDenial() denial {
	return paired(natsjs.MonitorDeny(), natsjs.MonitorGuards)
}

func destroyDenial() denial {
	buckets := []string{lease.Bucket, checkpoint.PointerBucket}
	return paired(natsjs.StreamDestroyDeny(buckets...), func(natsjs.ProbeScope) []natsjs.ProbeTarget {
		return natsjs.DestroyGuards(buckets...)
	})
}

func paired(subjects []string, guards func(natsjs.ProbeScope) []natsjs.ProbeTarget) denial {
	return denial{
		subjects: subjects,
		guards:   guards,
	}
}

func subjectsOf(denials []denial) []string {
	return lo.FlatMap(denials, func(row denial, _ int) []string {
		return row.subjects
	})
}

func guardsOf(denials []denial) func(natsjs.ProbeScope) []natsjs.ProbeTarget {
	return func(scope natsjs.ProbeScope) []natsjs.ProbeTarget {
		return lo.FlatMap(denials, func(row denial, _ int) []natsjs.ProbeTarget {
			return row.guards(scope)
		})
	}
}
