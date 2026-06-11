# go-workshop-data-exercise

Teaching Go, one workshop at a time

## Setup

### Where to get the data file from

Download from lichess.org: https://database.lichess.org/#standard_games,
pick July 2014 (small file but does have errors), download and run

```sh
cat ~/Downloads/lichess_db_standard_rated_2014-07.pgn.zst | zstd -do lichess_db_standard_rated_2014-07.pgn
```

### Start pulling the docker

```sh
docker compose up
```
