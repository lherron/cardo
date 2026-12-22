#!/usr/bin/env python3
"""Black-box process gates. --prove-red requires each break to hit its gate assertion."""

from pathlib import Path
import argparse
import harness
import json
import long_suite

from program_process import Host, Suite, handler_process, wait_nothing, worker_loop
from program_wire_cases import g2_call, g2_watch, g4, g6, g7


# What each wire-side gate's red leg breaks.
def live_case(claim):
    def check(suite, broken):
        from program_discovery import run
        return run(suite, claim, broken)
    return check


WIRE_BREAKS = {
    'discovery-start': 'proxy hides program contributions from discovery',
    'discovery-warm': 'proxy drops a restarted program from discovery',
    'discovery-client': 'proxy freezes reply generations',
    'discovery-tools': 'tool converter returns properties/required that differ from discovery',
    'G7': 'lag_resume refuses every ledger subscribe carrying after; leg 3 must fail no reset',
    'G6': 'disable the host liveness deadline while handlers keep answering',
    'G2-watch': 'the program connects without program=, so its waits write no alive line',
    'G2-call': 'the program connects without program=, so its waits write no alive line',
    'G4': 'the proxy swallows the lag event and holds the connection',
}

# Each wire-side gate's red leg must fail on this claim, not on its setup.
WIRE_GATES = {
    'discovery-start': (live_case('start'), 'discovery start: contribution is declared'),
    'discovery-warm': (live_case('warm'), 'discovery warm: restarted program operations remain in discovery'),
    'discovery-client': (live_case('client'), 'discovery client: refreshes after generation move'),
    'discovery-tools': (live_case('tools'), 'discovery tools: required and properties match declaration'),
    'G7': (g7, 'G7 no reset:'),
    'G6': (g6, 'G6 handler replies cannot hide silent loop'),
    'G2-watch': (g2_watch, 'G2-watch a program idle on a quiet watch is not restarted'),
    'G2-call': (g2_call, 'G2-call a program waiting on a call held past the deadline is not restarted'),
    'G4': (g4, 'G4 after lag the next reset equals graph.query at its fence'),
}


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--binary', required=True)
    parser.add_argument('--workdir', required=True)
    parser.add_argument('--prove-red', action='store_true')
    parser.add_argument('--log-dir')
    args = parser.parse_args()
    suite = Suite(args.binary, args.workdir)
    if args.prove_red:
        log = Path(args.log_dir or args.workdir)
        log.mkdir(parents=True, exist_ok=True)

    def plain(name, run):
        def job():
            run(suite)
            print(name, 'PASS', flush=True)
            return {'green': 'PASS'}
        return name, job

    def wire_gate(gate, run, claim):
        def job():
            run(suite, False)
            print(gate, 'PASS', flush=True)
            result = {'green': 'PASS'}
            if args.prove_red:
                try:
                    run(suite, True)
                except AssertionError as error:
                    assert str(error).startswith(claim), f'{gate} red failed on {error!r}, not on its claim {claim!r}'
                    (log / (gate + '.red.log')).write_text(json.dumps(
                        {'gate': gate, 'break': WIRE_BREAKS[gate], 'went_red': True, 'claim': claim,
                         'failure': str(error)}, indent=2) + '\n')
                    result['red'] = str(error)
                    print(gate, 'RED:', error, flush=True)
                else:
                    raise AssertionError(gate + ' break did not fail')
            return result
        return gate, job

    def process_gate(gate):
        run = getattr(suite, gate.lower())

        def job():
            run(False)
            print(gate, 'PASS', flush=True)
            result = {'green': 'PASS'}
            if args.prove_red:
                try: run(True)
                except AssertionError as error:
                    claim = 'G1 child host SIGKILL: child is gone' if gate == 'G1_child' else gate
                    assert str(error).startswith(claim), f'{gate} failed during setup: {error}'
                    (log / (gate + '.red.log')).write_text(str(error) + '\n')
                    result['red'] = str(error)
                    print(gate, 'RED:', error, flush=True)
                else: raise AssertionError(gate + ' break did not fail')
            return result
        return gate, job

    # Every gate serves its own hosts in its own directories, so they all run
    # at once; each gate's red leg still follows its green one. The first
    # failure, in this order, fails the suite once every gate has ended.
    jobs = [plain('worker', worker_loop), plain('handlers', handler_process), plain('wait-nothing', wait_nothing),
            plain('long-host-kill-child', lambda s: long_suite.long_host_kill(
                s.binary, s.work / 'long-host-kill', env=s.env))]
    jobs += [wire_gate(gate, run, claim) for gate, (run, claim) in WIRE_GATES.items()]
    jobs += [process_gate(gate) for gate in ['G1', 'G1_child', 'G2', 'G3', 'G5']]
    outcomes = harness.run_jobs(jobs, range(len(jobs)), lambda _, job: job[1]())
    results = {name: outcome for (name, _), outcome in zip(jobs, outcomes)}
    (suite.work / 'result.json').write_text(json.dumps(results, indent=2) + '\n')

if __name__ == '__main__': main()
