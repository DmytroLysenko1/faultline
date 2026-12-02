package rights

import (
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
)

type User struct {
	Name           string
	PublishDeny    []string
	SubscribeAllow []string
	SubscribeDeny  []string
	APIPrefix      natsjs.APIPrefix
}

func Roles() []string {
	return []string{
		IngesterName,
		ProcessorName,
		AllName,
	}
}

func Users() []User {
	return append(lo.Map(Roles(), func(name string, _ int) User {
		return Role(name)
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

func Role(name string) User {
	deny := slices.Concat(
		tokens.RoleDeny(),
		[]string{natsjs.InboxDeny},
		natsjs.StreamWriteDeny(),
		natsjs.StreamDestroyDeny(lease.Bucket, checkpoint.PointerBucket),
		natsjs.MonitorDeny(),
	)
	if name == IngesterName {
		deny = append(deny, natsjs.PublishOnlyDeny()...)
	}
	return User{
		Name:           name,
		PublishDeny:    deny,
		SubscribeAllow: natsjs.RoleSubAllow(name),
		SubscribeDeny:  natsjs.RoleSubDeny(tokens.IsolatedAPIPrefix),
		APIPrefix:      tokens.IsolatedAPIPrefix,
	}
}

func Provisioner() User {
	return User{
		Name:           ProvisionerName,
		PublishDeny:    slices.Concat(tokens.RoleDeny(), []string{natsjs.InboxDeny}, natsjs.MonitorDeny()),
		SubscribeAllow: natsjs.RoleSubAllow(ProvisionerName),
		SubscribeDeny:  natsjs.RoleSubDeny(tokens.IsolatedAPIPrefix),
		APIPrefix:      tokens.IsolatedAPIPrefix,
	}
}

func TokensOwner() User {
	return User{
		Name:        TokensName,
		PublishDeny: tokens.CommandDeny(),
		APIPrefix:   natsjs.LocalAPIPrefix,
	}
}
