"""Another local kernel as an ingest source (docs/cardo-lattice-v1.md §7.1).

The source supplies rows to an unfenced read handler returning ingest edits.
Only the kernel commits those edits and their exclusive checkpoint together.
"""
import json
import time
import sys
from cardo import mount, worker
from cardo.handlers import _Process, Context, Refusal, _error
from cardo.wire import Refused, Disconnected, CallTimeout


def connect(config):
    """A client of the source kernel the config names."""
    source = config['source']
    return mount(source['app'], root=config['root'], owner=source.get('owner'))


def check(config):
    """A live multi-owner source must be qualified at load, not first run."""
    try:
        with connect(config) as client:
            if config['source'].get('owner') is None and client.call('owner.list').get('default') is None:
                raise Refused('a graph/feed source needs a configured default or named owner',
                              {'fix': 'set source.owner to an owner from owner.list'}, code='owner_required')
    except (OSError, Disconnected):
        pass
    except Refused as error:
        if error.code not in ('mount_not_live', 'source_unavailable'):
            raise


def read(config, cursor, limit):
    """Rows after `cursor`, at most `limit`: (rows, next cursor, whether more wait)."""
    source = config['source']
    try:
        client = connect(config)
    except Refused as error:
        if error.code != 'mount_not_live':
            raise
        raise Refusal('source_unavailable', str(error),
                      'start the source mount; the feed retries with backoff') from error
    with client:
        if 'ledger' in source:
            args = {'source': source['ledger']}
            if cursor:
                args.update(after=cursor['seq'], incarnation=cursor['incarnation'])
            # One bounded catch-up connection. Live events after caught_up are
            # hints only; the next run always starts at the committed cursor.
            if not cursor:
                initial = client._opener(client._waits)
                try:
                    head = client._exchange(initial, 'events.subscribe', args, None)['result']
                finally:
                    initial.close()
                args.update(after=head.get('floor', 0), incarnation=head['incarnation'])
                client.close()
            stream = client._opener(client._waits)
            try:
                deadline = time.monotonic() + client.timeout
                request = client._request(stream, 'events.subscribe', args, deadline)
                reply = client._receive(stream, deadline)
                client._answer('events.subscribe', reply, request)
                rows = []
                end = cursor
                while True:
                    value = client._receive(stream, deadline)['event']
                    if value['kind'] == 'lag':
                        raise Refusal('source_lag', 'source ledger no longer retains the checkpoint',
                                      'declare a new feed binding after reconciling the lost source rows')
                    end = {'incarnation': value['incarnation'], 'seq': value['cursor']}
                    if value['kind'] == 'ledger.row':
                        rows.append(value['row']['payload'])
                        if len(rows) >= limit:
                            return rows, end, True
                    elif value['kind'] == 'caught_up':
                        return rows, end, False
            finally:
                stream.close()
        query = source['query']
        graph = query.get('graph')
        if graph is None:
            graphs = client.call('resync')['graphs']
            if len(graphs) != 1:
                raise Refusal('graph_required', 'query source needs one graph',
                              'set source.query.graph to a graph of the source owner')
            graph = next(iter(graphs))
        args = {'graph': graph, 'type': query['type']}
        if 'where' in query:
            args['where'] = query['where']
        rows = []
        while True:
            page = client.call('graph.query', args)
            rows.extend(page['rows'])
            if not page.get('next'):
                break
            args['after'] = page['next']
        old = (cursor or {}).get('rows', {})
        current = {row['id']: row for row in rows}
        changes = [(key, current.get(key)) for key in sorted(old.keys() | current.keys())
                   if old.get(key) != current.get(key)]
        page, more = changes[:limit], len(changes) > limit
        checkpoint = dict(old)
        rows = []
        for key, row in page:
            if row is None:
                rows.append(dict(old[key], removed=True))
                checkpoint.pop(key, None)
            else:
                rows.append(row)
                checkpoint[key] = row
        return rows, {'rows': checkpoint}, more


def main():
    """Serve the feed on stdio or, with --check, check its source config once."""
    if len(sys.argv) > 1 and sys.argv[1] == '--check':
        try:
            check(json.load(sys.stdin))
            print(json.dumps({'ok': True}))
        except Exception as error:
            print(json.dumps({'error': _error(error)}))
        return
    # Same supervisor protocol as cardo.program, with raw ingest calls rather
    # than graph-handler envelopes. Stdin EOF ends this source immediately.
    channel = worker._take_channel()
    lines = iter(worker._request_lines())
    config = json.loads(next(lines, ''))
    process = _Process()
    loaded = process.load({'name': config['directory'], 'dir': config['dir'],
                           'independent': True, 'sources': config['sources']})
    if loaded['violations']:
        raise ValueError(loaded['violations'])
    worker._write(channel, {'operations': [config['declaration']]})

    def step(args):
        try:
            rows, cursor, more = read(config, args.get('cursor'), args['limit'])
        except Refused as error:
            if error.code != 'lag':
                raise
            raise Refusal('source_lag', 'source ledger no longer retains the checkpoint',
                          'declare a new feed binding after reconciling the lost source rows') from error
        except (OSError, Disconnected, CallTimeout) as error:
            raise Refusal('source_unavailable', str(error),
                          'start the source mount; the feed retries with backoff') from error
        # No source row is acknowledged before its mapper succeeds. Empty
        # batches need no user call, but still advance across ledger holes.
        edits = []
        if rows:
            context = Context(None, lambda value: None)
            context.caller = 'cardo.sources.app'
            edits = process.call(config['operation'], {'arguments': {'rows': rows},
                                 'caller': context.caller}, context=context)['value']
            if not isinstance(edits, list):
                raise Refusal('feed_contract', 'feed mapper must return a list of ingest edits',
                              'return upsert or remove_by_key edits from the unfenced read handler')
        return {'cursor': cursor, 'edits': edits, 'more': more}
    for line in lines:
        reply = worker.reply(line, {config['declaration']['name']: step}, _error)
        if reply is not None:
            worker._send(channel, reply)
            if json.loads(reply).get('error', {}).get('code') == 'source_unavailable':
                # Publish the refusal first, then leave retry timing to the
                # supervisor. The cursor in the destination is unchanged.
                raise SystemExit(1)


if __name__ == '__main__':
    main()
