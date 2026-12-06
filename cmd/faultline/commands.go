package main

type command struct {
	run       func(current *process) int
	arguments bool
}

func commands() map[string]command {
	return map[string]command{
		commandAll: {
			run: allRole().run,
		},
		commandIngester: {
			run: ingesterRole().run,
		},
		commandProcessor: {
			run: processorRole().run,
		},
		commandProvision: {
			run: provisionCommand,
		},
		commandTokens: {
			run:       tokensCommand,
			arguments: true,
		},
		commandIdle: {
			run: withoutProcess(idleCommand),
		},
	}
}

func withoutProcess(run func() int) func(*process) int {
	return func(_ *process) int {
		return run()
	}
}

func commandOf(args []string) (command, bool) {
	if len(args) == 0 {
		return command{}, false
	}
	selected, found := commands()[args[0]]
	if !found || selected.arguments != (len(args) > 1) {
		return command{}, false
	}
	return selected, true
}

func realMain(current *process) int {
	selected, found := commandOf(current.Args)
	if !found {
		return fail(current.Stderr, asConfigError(errUsage))
	}
	return selected.run(current)
}
