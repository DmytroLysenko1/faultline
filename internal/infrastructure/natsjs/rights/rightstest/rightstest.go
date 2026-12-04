package rightstest

import (
	"github.com/nats-io/nats-server/v2/server"

	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsjstest"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/rights"
)

func Of(user string) (natsjstest.Rights, bool) {
	listed, found := rights.Lookup(user)
	return natsjstest.Rights{
		PublishDeny:    listed.PublishDeny,
		SubscribeAllow: listed.SubscribeAllow,
		SubscribeDeny:  listed.SubscribeDeny,
	}, found
}

func MappedUser(user string) natsjstest.MappedUser {
	granted, _ := Of(user)
	return natsjstest.MappedUser{
		CommonName: user,
		Rights:     granted,
	}
}

func Permissions(user string) *server.Permissions {
	granted, _ := Of(user)
	return granted.Permissions()
}
