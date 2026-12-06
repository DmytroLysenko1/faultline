package rightstest

import (
	"slices"
	"testing"

	"github.com/nats-io/nats-server/v2/server"
	"github.com/samber/lo"

	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsjstest"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/rights"
)

const (
	PublishLink        = "publish"
	FeedLink           = "feed"
	ControlLink        = "control"
	NoAuthAppUser      = "app"
	NoAuthAppPassword  = "pw"
	SystemAccount      = "SYS"
	singleNode         = 1
	streamAPIPrefix    = "$JS.API.STREAM."
	grantSubjectPrefix = "$KV.ingest_tokens."
)

type OpenByClient map[string][]string

func ClientName(user, link string) string {
	return Instance(user) + LinkSeparator + link
}

func EveryLinkOpens(user, subject string) OpenByClient {
	return OpenByClient{
		ClientName(user, PublishLink): {subject},
		ClientName(user, FeedLink):    {subject},
		ClientName(user, ControlLink): {subject},
	}
}

func OpenedRights(open OpenByClient) func(string) (natsjstest.Rights, bool) {
	return func(clientName string) (natsjstest.Rights, bool) {
		granted, known := ByClientName(clientName)
		granted.PublishDeny = lo.Reject(granted.PublishDeny, func(deny string, _ int) bool {
			return coversAny(deny, open[clientName])
		})
		return granted, known
	}
}

func coversAny(deny string, opened []string) bool {
	return slices.ContainsFunc(opened, func(subject string) bool {
		return server.SubjectMatchesFilter(subject, deny)
	})
}

func StartOpened(tb testing.TB, open OpenByClient) *natsjstest.Cluster {
	tb.Helper()
	return natsjstest.Start(tb, singleNode, natsjstest.WithAuth(natsjstest.NamedAuth{
		RightsOf: OpenedRights(open),
	}))
}

func Certified(tb testing.TB, options *natsjs.ConnOptions, mapped *natsjstest.Mapped, user string) *natsjs.ConnOptions {
	tb.Helper()
	client := mapped.Client(tb, user)
	certified := *options
	certified.CredsFile = ""
	certified.TLSCAFile = mapped.Authority.CAFile
	certified.TLSCertFile = client.CertFile
	certified.TLSKeyFile = client.KeyFile
	certified.Identity = natsjs.Identity{
		CertificateNames: natsjs.CertificateNames(natsjstest.Leaf(tb, client)),
	}
	return &certified
}

func MappedRoles(options *server.Options) {
	natsjstest.MappedUsers(MappedUser(rights.ProcessorName), MappedUser(rights.ProvisionerName))(options)
}

func AppAsNoAuth(options *server.Options) {
	options.Users = []*server.User{
		{
			Username:    NoAuthAppUser,
			Password:    NoAuthAppPassword,
			Permissions: Permissions(rights.ProcessorName),
		},
	}
	options.NoAuthUser = NoAuthAppUser
}

func WithoutSystemAccount(options *server.Options) {
	options.NoSystemAccount = true
}

func SystemAccountOnly(options *server.Options) {
	options.SystemAccount = SystemAccount
	options.Accounts = []*server.Account{
		server.NewAccount(SystemAccount),
	}
}

func PlaintextAllowed(options *server.Options) {
	options.AllowNonTLS = true
}

func SilencedProbes(tb testing.TB, url string) *natsjstest.Proxy {
	tb.Helper()
	proxy := natsjstest.StartProxy(tb, url)
	proxy.Silence(streamAPIPrefix, grantSubjectPrefix)
	return proxy
}
