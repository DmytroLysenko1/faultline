#!/usr/bin/env bash
set -euo pipefail

if (($# != 0)); then
	echo "usage: lscpu -p=CPU,CORE | $0" >&2
	exit 2
fi
awk -F, '
	function take(cpu) { taken[cpu] = 1; return cpu }
	function next_cpu(avoided, i) {
		for (i = 1; i <= count; i++) if (!(cpus[i] in taken) && core[cpus[i]] != avoided) return take(cpus[i])
		for (i = 1; i <= count; i++) if (!(cpus[i] in taken)) return take(cpus[i])
	}
	function note(first, first_cpu, second, second_cpu) {
		if (core[first_cpu] != core[second_cpu]) return
		shared = shared (shared == "" ? "" : "; ") first " and " second " share core " core[first_cpu]
	}
	/^[0-9]+,[0-9]+$/ {
		cpus[++count] = $1
		core[$1] = $2
		if (whole == "" && $2 in halves) whole = $2
		halves[$2]++
	}
	END {
		if (count < 4) {
			print "load-cpus: 4 CPUs are needed, the machine shows " count + 0 >"/dev/stderr"
			exit 1
		}
		for (i = 1; i <= count && whole != ""; i++) {
			if (core[cpus[i]] == whole && !(cpus[i] in taken)) program[++found] = take(cpus[i])
			if (found == 2) break
		}
		while (found < 2) program[++found] = next_cpu("")
		nats = next_cpu(core[program[1]])
		generator = ""
		for (i = 1; i <= count && generator == ""; i++) {
			cpu = cpus[i]
			if (!(cpu in taken) && core[cpu] != core[nats] && core[cpu] != core[program[1]] && core[cpu] != core[program[2]]) generator = take(cpu)
		}
		if (generator == "") generator = next_cpu(core[program[1]])
		note("ingester", program[1], "processor", program[2])
		note("program", program[1], "NATS", nats)
		note("program", program[1], "generator", generator)
		if (core[program[1]] != core[program[2]]) {
			note("program", program[2], "NATS", nats)
			note("program", program[2], "generator", generator)
		}
		note("NATS", nats, "generator", generator)
		printf "%s,%s\t%s\t%s\t%s\t%s\t%s\n", program[1], program[2], program[1], program[2], nats, generator, (shared == "" ? "no two of them share a core" : shared)
	}'
