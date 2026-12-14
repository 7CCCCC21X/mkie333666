"""Offline data checks for the prompt package. This script never connects or trades."""
import csv, json, re, hashlib
from pathlib import Path
from collections import defaultdict
from datetime import datetime, timezone, timedelta
from decimal import Decimal
root=Path(__file__).resolve().parent
fixture=root/'fixtures'
def load(name):
    return json.loads((fixture/name).read_text(encoding='utf-8'))
def bjt(t):
    return datetime.fromtimestamp(t,timezone(timedelta(hours=8))).strftime('%Y-%m-%d %H:%M:%S')
def validate():
    if not __debug__:
        raise RuntimeError("Run without the -O flag.")
    config=json.loads((root/'watchlist.json').read_text(encoding='utf-8'))
    accounts={x['address']:x['name'] for x in config['accounts']}
    groups=['funding_and_relay','upstream_only','shared_collection_only','peripheral_only']
    wallets=list(accounts)+[a for g in groups for a in config[g]]
    assert not config['live_allowlist'] and len(config['accounts'])==len(accounts)==13
    assert sum(x['paper_signal'] for x in config['accounts'])==12
    assert len(set(wallets))==len(wallets)==56 and all(re.fullmatch('0x[0-9a-f]{40}',w)for w in wallets)
    balances=load('balances.json')['balances_wei']
    assert set(balances)==set(wallets)
    above=[w for w in balances if int(balances[w])>1000*10**18]
    assert len(above)==8 and [accounts[w] for w in above if w in accounts]==['mkie333666']
    discovery=load('discovery.json')
    assert len(discovery['events'])==8
    known=set(discovery['known_funding_addresses'])
    seen=set()
    for event in discovery['events']:
        a,b=event['from_address'],event['to_address']
        if a in known:
            known.add(b)
            if b in discovery['mock_account_lookup']:
                seen.add(accounts[b])
    assert seen==set(discovery['expected_new_watch_only']) and len(seen)==3
    market=load('market.json')
    txs=set()
    orders=set()
    bins=defaultdict(list)
    stage=None
    with (fixture/'orderfilled.jsonl').open(encoding='utf-8') as f:
        for line in f:
            row=json.loads(line)
            h=row['transactionHash']
            key=(h,int(row['logIndex'],16))
            block=(int(row['blockNumber'],16),key[1])
            assert stage is None or stage<block
            stage=block
            assert key not in txs
            txs.add(key)
            topic,oh,who,peer=row['topics']
            assert topic==market['topic0'] and '0x'+peer[-40:]==row['address']==market['exchange']
            orders.add(oh)
            target='0x'+who[-40:]
            data=row['data'][2:]
            a,b,c,d,fee=[int(data[i:i+64],16) for i in range(0,len(data),64)]
            assert bool(a)!=bool(b)
            direction=market['tokenDirections'][str(a or b)]
            tt=int(row['blockTimestamp'],16)
            assert market['startTimeUnixSec']<=tt<market['endTimeUnixSec']
            bins[target,'SELL' if a else 'BUY',direction].append((tt,oh,d if a else c,c if a else d,h))
    assert len(txs)==977 and len(orders)==28 and len(bins)==6
    with (fixture/'expected_actions.csv').open(encoding='utf-8-sig',newline='') as f:
        for rec in csv.DictReader(f):
            events=bins.pop((rec['address'],rec['action'],rec['direction']))
            assert rec['name']==accounts[rec['address']]
            assert (rec['first_bjt'],rec['last_bjt'])==(bjt(events[0][0]),bjt(events[-1][0]))
            assert int(rec['fills'])==len(events)
            assert int(rec['distinct_orders'])==len(set(ev[1] for ev in events))
            assert int(Decimal(rec['gross_usdt'])*10**18)==sum(ev[2] for ev in events)
            assert int(Decimal(rec['shares'])*10**18)==sum(ev[3] for ev in events)
            assert rec['first_tx']==events[0][4]
    assert not bins
    print('OK | 56 wallets | 13 Predict | 12 paper | 0 live | 3 discoveries | 1 Predict above 1,000 | 977 logs | 28 orders | 6 action groups')
if __name__=='__main__':
    validate()
