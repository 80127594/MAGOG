
# MAGOG

## Usage

`magog.py <module> [verb] [object] [options]`

Supported modules: catalog, library

Supports partial command matching, e.g. `cat sh` in lieu of `catalog show`

All commands with tabular output support `--csv` option.

### catalog

Supported verbs: `update`, `show`, `search`

#### update

Updates the catalog.

Supported options:    
`--source` specifies a URL or path to catalog snapshot

#### search

Requires object: query

Searches catalog for products matching query on title or slug.

Supported options:    
`--game`, `--dlc`, `--pack` matches products only of the specified type(s)

Strict matching unless '%' wildcard in query pattern.

#### show

Requires object: `product_id`

Shows builds available for product_id

Supported options:    
`--dlc` show dlc available for product_id in catalog    
`build_id` show products which participate in build_id and their historical name    

### library

Supported verbs: `scan`, `link`, `show`, `remove`


#### scan

Scan library and ingest any installers. Automatically invokes `link` after.

Supported options:    
`--path` override path from config file    
`-r` scan recursively

#### link

Rebuild link table between library files and catalog products

#### remove

Remove entries from library

Supported options:    
`product_id` remove all entries for specified product    
`product_id` build_id remove only file for the specified build    
`--all` purge library

#### show

Default: show staleness report - any products in library that do not have latest catalog version.    
Supported options:    
`--all` show all products in library even current
`--stale <n>` show only products at least `n` days out of date    

Supported arguments:    
`product_id` list builds for this product which have artifacts in library and how many components
`product_id build_id`report filename of any backed up artifacts of this build

## Requirements

1. [Binary Refinery](https://github.com/binref/refinery/)

## Setup

1. git clone
2. install -r requirements.txt
3. set paths to library and catalog in config.toml
4. run magog.py (-h for builtin help)
