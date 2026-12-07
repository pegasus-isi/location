#!/usr/bin/env python3

import random
import sys

from opensearchpy import OpenSearch
import os
from datetime import datetime, timedelta
import hashlib
from pprint import pprint


def transform(data):
    """
    Transform the data. Examples:
    - update the lat/long for a site
    - tag a record as a ACCESS job
    Note: multiple transformations can be applied to a single record.
    """
    data['tags'] = []

    # Colorado
    if data['organization'] == 'COLORADO-AS':
        data['latitude'] = '40.0039'
        data['longitude'] = '-105.2669'
        data['geohash'] = '9xj5'

    # Kent
    if data['organization'] == 'OARNET-AS':
        data['latitude'] = '40.8670'
        data['longitude'] = '-81.4374'
        data['geohash'] = 'dpq4'

    # IU
    if data['organization'] == 'IU-RESEARCH':
        data['latitude'] = '39.1682'
        data['longitude'] = '-86.5230'
        data['geohash'] = 'dnfq'
        if 'jetstream' in data['subdomain'].lower():
            data['tags'].append('ACCESS')

    # LSU
    if data['organization'] == 'LSU':
        data['latitude'] = '29.967'
        data['longitude'] = '-90.053'
        data['geohash'] = '9wh0'

    # LSUHEALTHSCIENCESCTR
    if data['organization'] == 'LSUHEALTHSCIENCESCTR':
        data['latitude'] = '29.967'
        data['longitude'] = '-90.053'
        data['geohash'] = '9wh0'

    # MGHPCC
    if data['organization'] == 'MGHPCC-AS':
        data['latitude'] = '42.2032'
        data['longitude'] = '-72.6254'
        data['geohash'] = 'drt2'

    # Merit
    if data['organization'] == 'MERIT-AS-14':
        data['latitude'] = '42.283'
        data['longitude'] = '-83.735'
        data['geohash'] = 'dps2'

    # NCSA
    if data['organization'] == 	'NCSA-AS':
        data['latitude'] = '40.1106'
        data['longitude'] = '-88.2283'        
        data['geohash'] = 'dp3w'
        data['tags'].append('ACCESS')

    # Optiputer
    if data['organization'] == 	'OPTIPUTER':
        data['latitude'] = '32.8801'
        data['longitude'] = '-117.2340'        
        data['geohash'] = '9mud'
    
    # PSC
    if data['organization'] == 'PSCNET-HS-TEST-AS':
        data['latitude'] = '40.450'
        data['longitude'] = '-79.950'
        data['geohash'] = 'dqch'
        if 'bridges' in data['subdomain'].lower():
            data['tags'].append('ACCESS')
        if 'neocortex' in data['subdomain'].lower():
            data['tags'].append('ACCESS')

    # Purdue
    if data['organization'] == 'PURDUE' or data['organization'] == 'PURDUE-RESEARCH':
        data['organization'] == 'PURDUE-RESEARCH'
        data['latitude'] = '40.434'
        data['longitude'] = '-86.929'
        data['geohash'] = 'dp4j'
        if 'rcac' in data['subdomain'].lower():
            data['tags'].append('ACCESS')

    # SDSC
    if data['organization'] == 	'SDSC-AS':
        if 'expanse' in data['subdomain'].lower():
            data['tags'].append('ACCESS')
    
    # TACC
    if data['organization'] == 	'TACCNET':
        data['latitude'] = '30.285'
        data['longitude'] = '-97.733'
        data['geohash'] = '9v6k'
        if 'stampede' in data['subdomain'].lower():
            data['tags'].append('ACCESS')

    # U Arkansas
    if data['organization'] == 'UARK-FAYETTEVILLE':
        data['latitude'] = '36.0821'
        data['longitude'] = '-94.1718'
        data['geohash'] = '9ymj'

   # U Chicago
    if data['organization'] == 'U-CHICAGO-AS':
        data['latitude'] = '41.7897'
        data['longitude'] = '-87.5997'
        data['geohash'] = 'dp3t'

    # UW
    if data['organization'] == 'UW-RESEARCH':
        data['latitude'] = '47.659'
        data['longitude'] = '-122.305'
        data['geohash'] = 'c23p'
    
    # Wisc (BRUWS-AS3128)
    if data['organization'] == 'BRUWS-AS3128':
        data['latitude'] = '43.075'
        data['longitude'] = '-89.417'
        data['geohash'] = 'dp8m'

    # convert tags a string
    if data['tags']:
        data['tags'] = ','.join(sorted(data['tags']))
    else:
        data['tags'] = ''


def insert(data, day, os_client):
    """
    Insert the transformed data into the database.
    """
    
    ts = day.strftime('%Y-%m-%dT23:59:59')
    data['timestamp'] = ts

    ts_year = day.strftime('%Y')

    # calculate the id in a deterministic way
    id_string = f"{data['organization']}-{data['subdomain']}-{ts}"
    id = hashlib.sha256(id_string.encode('utf-8')).hexdigest()

    index_name = f"aggregated-job-locations-{ts_year}"
    os_client.index(index=index_name, id=id, body=data)


def process_day(day, os_client):
    
    dayplus1 = day + timedelta(days=1)
    body = {
        "query": {
            "range": {
                "timestamp": {
                    "gte": day.strftime("%Y-%m-%dT00:00:00"),
                    "lt": dayplus1.strftime("%Y-%m-%dT00:00:00")
                }
            },
        },
        "aggs": {
            "job_count": {
                "multi_terms": {
                    "terms": [
                        {
                            "field": "organization.keyword"
                        },
                        {
                            "field": "subdomain.keyword"
                        }
                    ],
                    "size": 10000
                },
                "aggs": {
                    "hits": {
                        "top_hits": {
                            "_source": {
                                "includes": [
                                    "organization",
                                    "subdomain",
                                    "geohash",
                                    "latitude",
                                    "longitude",
                                ]
                            },
                            # explicit sort: score-sorted top_hits under
                            # multi_terms hits a NullPointerException in
                            # OpenSearch 3.9 (scorer is null)
                            "sort": [{"timestamp": {"order": "desc"}}],
                            "size": 1
                        }
                    }
                }
            }
        },
        "size": 0  # Set size to 0 to only get aggregation results
    }
    resp = os_client.search(
        index="job-locations-*",
        body=body
    )
    if resp['_shards'].get('failed'):
        raise Exception(f"Search for {day.strftime('%Y-%m-%d')} had shard failures: {resp['_shards'].get('failures')}")
    print(f"\n\nJobs for {day.strftime('%Y-%m-%d')}: {resp['hits']['total']['value']}")
    
    # massage the data into simple records, and insert into new index
    if resp['aggregations']['job_count']['buckets']:
        
        for hit in resp['aggregations']['job_count']['buckets']:

            data = hit['hits']['hits']['hits'][0]['_source'].copy()
            data['job_count'] = hit['doc_count']

            # Skip if the organization is in the ignore list
            if data["organization"] in ["N/A", "ISI-AS"]:
                continue

            transform(data)

            pprint(data)
    
            insert(data, day, os_client)


if __name__ == "__main__":
    # Example usage
    os_url = os.getenv('OPENSEARCH_URL', 'http://opensearch.opensearch:9200')
    os_user = os.getenv('OPENSEARCH_USER', None)
    os_password = os.getenv('OPENSEARCH_PASSWORD', None)
    os_verify_certs = os.getenv('OPENSEARCH_VERIFY_CERTS', 'false').lower() in ('1', 'true', 'yes')

    os_client = OpenSearch(
        hosts=[os_url],
        http_auth=(os_user, os_password) if os_user and os_password else None,
        verify_certs=os_verify_certs,
        ssl_show_warn=os_verify_certs,
        timeout=500
    )
    
    if not os_client.ping():
        raise Exception(f"OpenSearch cluster {os_url} is down!")
     
    # always process the last 8 days
    for i in range(8):
        day = datetime.now() - timedelta(days=i)
        process_day(day, os_client)
   
    # and a few random days in the past, to apply any changes to
    # the transformation function
    for i in range(10):
        days_ago = random.randint(5, 365*3)
        day = datetime.now() - timedelta(days=i*30)
        process_day(day, os_client)
    
   
    
    
