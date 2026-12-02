#!/usr/bin/env python3
"""Dota 2 data verification and match analysis with Apache Spark.

Run from this project's docker/ directory (in bash):
    JARS=/opt/spark/extra-jars/hadoop-aws-3.4.1.jar,/opt/spark/extra-jars/bundle-2.24.6.jar,/opt/spark/extra-jars/wildfly-openssl-1.1.3.Final.jar
    docker compose exec -T spark-master /opt/spark/bin/spark-submit \
      --master spark://spark-master:7077 --deploy-mode client \
      --driver-memory 768m --executor-memory 1g --total-executor-cores 2 \
      --conf spark.executor.cores=2 --jars "$JARS" \
      /opt/betty/phase3/after/dota2_project.py --part 0

Add --hold-ui 240 to inspect the live UI after the checks.

Part 0 verifies raw data and storage. Q0 documents one complete row per table.
Parts 1-4 contain the analytical queries.
"""

import argparse
from contextlib import redirect_stdout
import datetime
from html import escape
import json
import os
from pathlib import Path
import time

from pyspark.sql import SparkSession, Window, functions as F


# =============================================================================
# Dataset paths, Spark settings, and expected row counts.
# =============================================================================
TEAM = "vbudani1-ssreeka3"
ROOT = Path("/opt/betty")
TICKS_PATH = "s3a://betty/raw/ticks/*.parquet"
MATCHES_PATH = "s3a://betty/raw/matches.parquet"
RESULTS_DIR = ROOT / "evidence"
EVENT_LOG_DIR = ROOT / "artifacts/events"
SHUFFLE_PARTITIONS = 64
EXPECTED_TICK_ROWS = 189_040_980
EXPECTED_MATCHES = 9_385


# =============================================================================
# Spark session and output helpers.
# =============================================================================
def build_spark(part, run_name):
    EVENT_LOG_DIR.mkdir(parents=True, exist_ok=True)
    spark = (
        SparkSession.builder
        .appName(f"dota2-{TEAM}-part{part}-{run_name}")
        .master("spark://spark-master:7077")
        .config("spark.driver.host", "spark-master")
        .config("spark.driver.bindAddress", "0.0.0.0")
        .config("spark.ui.bindAddress", "0.0.0.0")
        .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000")
        .config("spark.hadoop.fs.s3a.access.key", os.environ["MINIO_ROOT_USER"])
        .config("spark.hadoop.fs.s3a.secret.key", os.environ["MINIO_ROOT_PASSWORD"])
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config("spark.hadoop.fs.s3a.endpoint.region", "us-east-1")
        .config("spark.hadoop.fs.s3a.aws.credentials.provider",
                "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider")
        .config("spark.sql.shuffle.partitions", str(SHUFFLE_PARTITIONS))
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.eventLog.enabled", "true")
        .config("spark.eventLog.compress", "false")
        .config("spark.eventLog.dir", str(EVENT_LOG_DIR))
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark


def save_plan(df, filename):
    """Save the DataFrame's initial formatted execution plan."""
    with filename.open("w") as file:
        with redirect_stdout(file):
            df.explain("formatted")
    print(f"Plan saved: {filename}")


def save_results(filename, results):
    filename.parent.mkdir(parents=True, exist_ok=True)
    filename.write_text(json.dumps(results, indent=2))
    print(f"Results saved: {filename}")


# =============================================================================
# PART 0 -- Verify the raw tables and a real MinIO write/read.
# Check source counts, match identifiers, and persistent storage access.
# =============================================================================
def part_0(run_name, hold_ui=0):
    out = RESULTS_DIR / run_name / "setup"
    out.mkdir(parents=True, exist_ok=False)
    spark = build_spark("0", run_name)

    try:
        spark.sparkContext.setJobGroup("setup", "Part 0: raw data verification")

        # Select analytical fields from player observations.
        ticks = spark.read.parquet(TICKS_PATH).select(
            "match_id", "slot", "tick", "game_time", "hero",
            "net_worth", "kills", "xp", "level"
        )

        # One row per match, including its eventual winner.
        matches = spark.read.parquet(MATCHES_PATH).select(
            "match_id", "radiant_win", "start_time", "duration_sec"
        )

        tick_count = ticks.count()
        match_count = matches.count()
        assert tick_count == EXPECTED_TICK_ROWS, "Snapshot row count differs"
        assert match_count == EXPECTED_MATCHES, "Match row count differs"
        print(f"PASS | player snapshots | {tick_count:,} rows")
        print(f"PASS | match metadata   | {match_count:,} rows")

        # Collect only the bounded list of distinct IDs, not the raw rows.
        match_ids = {
            row.match_id for row in matches.select("match_id").distinct()
            .limit(EXPECTED_MATCHES + 1).collect()
        }
        tick_ids = {
            row.match_id for row in ticks.select("match_id").distinct()
            .limit(EXPECTED_MATCHES + 1).collect()
        }
        assert len(match_ids) == EXPECTED_MATCHES, "Duplicate or missing match IDs"
        assert tick_ids == match_ids and None not in match_ids, "Match IDs differ"
        assert matches.filter("radiant_win is null").count() == 0, "Missing winners"
        print(f"PASS | matching IDs     | {len(match_ids):,} unique matches")

        sample = ticks.select(
            "match_id", "slot", "hero", "game_time", "net_worth", "kills"
        ).limit(3).collect()
        print("\nThree example player snapshots:")
        for row in sample:
            print(row.asDict())

        # Spark reports both the driver and its separate worker executor.
        addresses = []
        iterator = spark.sparkContext._jsc.sc().getExecutorMemoryStatus().keysIterator()
        while iterator.hasNext():
            addresses.append(str(iterator.next()))
        assert len(addresses) >= 2, "No separate worker executor registered"
        print("PASS | separate worker  | " + ", ".join(addresses))

        # Write a count summary to MinIO and verify its persisted values.
        output_path = f"s3a://betty/setup/{run_name}/row-counts"
        counts = spark.createDataFrame(
            [("player_snapshots", tick_count), ("match_metadata", match_count)],
            ["table_name", "rows"]
        )
        save_plan(counts, out / "plan.txt")
        counts.write.mode("error").parquet(output_path)
        reread = {
            row.table_name: row.rows
            for row in spark.read.parquet(output_path).collect()
        }
        assert reread == {
            "player_snapshots": EXPECTED_TICK_ROWS,
            "match_metadata": EXPECTED_MATCHES
        }, "Persisted counts differ"
        print(f"PASS | MinIO write/read | {output_path}")

        manifest = json.loads((ROOT / "config/data-manifest.json").read_text())
        results = {
            "run": run_name, "question": "setup", "source": "s3a://betty/raw",
            "revision": manifest["revision"],
            "application_id": spark.sparkContext.applicationId,
            "spark_version": spark.version, "master": spark.sparkContext.master,
            "created_utc": datetime.datetime.now(datetime.timezone.utc).isoformat(),
            "tick_rows": tick_count, "metadata_rows": match_count,
            "unique_metadata_matches": len(match_ids),
            "unique_tick_matches": len(tick_ids), "match_id_sets_equal": True,
            "sample_player_rows": [row.asDict() for row in sample],
            "executor_addresses_including_driver": addresses,
            "persistent_read_write_passed": True,
            "proof_output": output_path, "passed": True,
        }
        save_results(out / "result.json", results)
        save_results(RESULTS_DIR / "part0-counts.json", results)
        print("PASS | Part 0 complete  | raw data checks passed")
        if hold_ui:
            print(f"Keeping the Spark UI open for {hold_ui} seconds: http://localhost:4040")
            time.sleep(hold_ui)
    finally:
        spark.stop()


# =============================================================================
# Q0 -- Explain one complete player row and its matching match record.
# =============================================================================
def q0(run_name, hold_ui=0):
    out = RESULTS_DIR / run_name / "q0"
    out.mkdir(parents=True, exist_ok=False)
    spark = build_spark("q0", run_name)
    try:
        # Read the directory directly; keep every column in both tables.
        ticks = spark.read.parquet("s3a://betty/raw/ticks/")
        matches = spark.read.parquet(MATCHES_PATH)

        # Choose one match, then one player snapshot belonging to that match.
        match_row = matches.limit(1).collect()[0]
        player_row = ticks.filter(
            F.col("match_id") == match_row.match_id
        ).limit(1).collect()[0]

        # Plain-language descriptions; repeated player fields reuse the same meaning.
        player_fields = {
            "match_id": "Match identifier; connects this snapshot to the match table.",
            "tick": "Raw replay engine tick; an ordering number, not seconds.",
            "game_time": "Recorded replay time in seconds; not yet verified as game-horn time.",
            "slot": "Player index: 0-4 belong to Radiant; 5-9 belong to Dire.",
            "hero": "Name of the game character this player controls.",
            "x": "Hero's position along the map's x axis.",
            "y": "Hero's position along the map's y axis.",
            "hp": "Health remaining at this observation.",
            "max_hp": "Maximum health at this observation.",
            "mana": "Remaining mana, the resource used to cast abilities.",
            "max_mana": "Maximum mana at this observation.",
            "gold": "Unreliable-gold balance reported by the parser; not total wealth.",
            "net_worth": "Total wealth reported for this hero at this observation.",
            "xp": "Accumulated experience points at this observation.",
            "is_alive": "Whether the hero is alive at this observation.",
            "waiting_to_spawn": "Whether the replay marks the hero as waiting to spawn.",
            "respawn_seconds": "Recorded remaining wait before respawning, in seconds.",
            "kills": "Hero-kill count so far in the match.",
            "deaths": "Death count so far in the match.",
            "assists": "Kill-assist count so far in the match.",
            "last_hits": "Last-hit counter at this observation.",
            "denies": "Deny counter at this observation.",
            "level": "Hero's current level.",
            "str": "Current strength attribute.",
            "agi": "Current agility attribute.",
            "int_": "Current intelligence attribute.",
            "armor": "Current physical armor value.",
            "move_speed": "Current movement-speed value.",
        }
        match_fields = {
            "match_id": "Match identifier; the link to the player-snapshot table.",
            "league_id": "Identifier of the league or tournament.",
            "league_name": "League or tournament name.",
            "league_tier": "Recorded competition category, such as PROFESSIONAL.",
            "start_time": "Match start as Unix time: seconds since 1970-01-01 UTC.",
            "duration_sec": "Completed match's duration, in seconds.",
            "radiant_win": "Final outcome: true means Radiant won; false means Dire won.",
            "radiant_team_id": "Recorded identifier for the Radiant team.",
            "dire_team_id": "Recorded identifier for the Dire team.",
            "cluster_id": "Recorded replay-server cluster identifier.",
            "replay_salt": "Recorded replay identifier component used in the replay URL.",
            "replay_url": "Download address for the original compressed game replay.",
            "status": "Dataset pipeline's processing status for this match.",
            "fetched_at": "Recorded time when the data pipeline fetched match information.",
            "downloaded_at": "Recorded time when the pipeline downloaded the replay.",
            "parsed_at": "Recorded time when the pipeline parsed the replay.",
        }
        final_stats = {
            "hero_id": "hero identifier.",
            "kills": "final hero-kill count.",
            "deaths": "final death count.",
            "assists": "final kill-assist count.",
            "gpm": "end-of-match gold-per-minute statistic.",
            "xpm": "end-of-match experience-per-minute statistic.",
            "networth": "final total wealth.",
            "position": "position label supplied by STRATZ.",
            "role": "role label supplied by STRATZ.",
            "gpm_per_min": "sequence of gold-per-minute observations.",
            "xpm_per_min": "sequence of experience-per-minute observations.",
            "networth_per_min": "sequence of wealth observations by minute.",
            "hero_damage_per_min": "sequence of hero-damage observations by minute.",
            "tower_damage_per_min": "sequence of tower-damage observations by minute.",
            "last_hits_per_min": "sequence of last-hit observations by minute.",
        }
        draft_fields = {
            "is_pick": "pick/ban flags: true for a pick, false for a ban.",
            "hero_id": "hero identifiers involved in the picks and bans.",
            "order": "recorded order of the pick/ban entries.",
            "is_radiant": "team-side flags: true for Radiant, false for Dire.",
            "banned_ok": "recorded banned_ok flags; exact interpretation is not verified.",
        }

        markdown = [
            "# Q0: One complete row from each input table", "",
            f"Spark application: `{spark.sparkContext.applicationId}`", "",
            f"Both records belong to match **{match_row.match_id}**. "
            "The first is one player's state at one observation; the second "
            "describes the completed match. These are examples, not random samples.", "",
            "Every column is included. `null` means missing; lists retain their "
            "complete values. Per-minute arrays are described as recorded sequences; "
            "their exact sampling and cumulative-versus-interval meaning still need validation.", "",
            "Field reference: [publisher's dataset card]"
            "(https://huggingface.co/datasets/wolframko/betty-dota2/blob/main/README.md). "
            "Parser bookkeeping fields are described by their names; the undocumented "
            "banned_ok interpretation is explicitly marked as unverified.", "",
        ]
        for title, path, table, row in [
            ("Player snapshot", "s3a://betty/raw/ticks/", ticks, player_row),
            ("Match record", MATCHES_PATH, matches, match_row),
        ]:
            markdown += [f"## {title}", "", f"Source: `{path}`", "",
                         f"**One complete row; {len(table.columns)} columns.**", "",
                         "| Field | Value | Explanation |", "|---|---|---|"]
            for column in table.columns:
                if title == "Player snapshot":
                    if column.startswith("item_"):
                        explanation = f"Item in inventory slot {column[5:]} (slots 0-5)."
                    else:
                        explanation = player_fields[column]
                elif column in match_fields:
                    explanation = match_fields[column]
                elif column.startswith(("stratz_pb_", "replay_pb_")):
                    source, stat = column.split("_pb_", 1)
                    explanation = f"{source.upper()} draft: " + draft_fields[stat]
                else:
                    player, stat = column.split("_", 1)
                    explanation = f"Player {player[1:]}: " + final_stats[stat]
                value = json.dumps(row[column], ensure_ascii=False, default=str)
                value = escape(value).replace("|", "&#124;")
                markdown.append(f"| {column} | {value} | {explanation} |")
            markdown.append("")
            print(f"Q0: one complete {title.lower()}; "
                  f"{len(table.columns)} explained fields", flush=True)

        filename = out / "sample-rows.md"
        filename.write_text("\n".join(markdown), encoding="utf-8")
        print(f"Sample rows and explanations saved: {filename}", flush=True)
        if hold_ui:
            print(f"Keeping the Spark UI open for {hold_ui} seconds: http://localhost:4040")
            time.sleep(hold_ui)
    finally:
        spark.stop()


# =============================================================================
# PART 1 -- Q1: Comeback frequency by wealth deficit.
# =============================================================================
def part_1(spark):
    ticks = spark.read.parquet("s3a://betty/raw/ticks/").select(
        "match_id", "slot", "tick", "game_time", "net_worth", "kills"
    )
    matches = spark.read.parquet(MATCHES_PATH).select("match_id", "radiant_win")

    origins = ticks.groupBy("match_id").agg(
        F.min("game_time").alias("first_recorded_time")
    )
    origins = F.broadcast(origins)
    timed_ticks = ticks.join(origins, "match_id").withColumn(
        "elapsed_seconds", F.col("game_time") - F.col("first_recorded_time")
    )
    candidates = timed_ticks.filter(
        (F.col("elapsed_seconds") >= 1195) & (F.col("elapsed_seconds") <= 1200)
    ).filter("slot between 0 and 9")

    player_window = Window.partitionBy("match_id", "slot").orderBy(
        F.desc("game_time"), F.desc("tick")
    )
    snapshot = candidates.withColumn("row_number", F.row_number().over(player_window))
    snapshot = snapshot.filter("row_number = 1")

    team_states = snapshot.groupBy("match_id").agg(
        F.count("*").alias("players"),
        F.countDistinct("slot").alias("slots"),
        F.count("net_worth").alias("wealth_present"),
        F.count("kills").alias("kills_present"),
        F.sum(F.when(F.col("slot") < 5, F.col("net_worth"))
              .otherwise(-F.col("net_worth"))).alias("net_worth_diff")
    )
    team_states = team_states.filter(
        "players = 10 and slots = 10 and wealth_present = 10 and kills_present = 10"
    )

    games = team_states.join(matches, "match_id")
    games = games.filter("net_worth_diff != 0")
    comeback = (
        ((F.col("net_worth_diff") < 0) & F.col("radiant_win")) |
        ((F.col("net_worth_diff") > 0) & ~F.col("radiant_win"))
    )
    deficit_band = (
        F.when(F.abs("net_worth_diff") < 1000, "1-999")
        .when(F.abs("net_worth_diff") < 3000, "1000-2999")
        .when(F.abs("net_worth_diff") < 5000, "3000-4999")
        .otherwise("5000+")
    )

    games = games.withColumn("deficit", deficit_band)
    games = games.withColumn("comeback", comeback.cast("long"))
    result = games.groupBy("deficit").agg(
        F.count("*").alias("matches"),
        F.sum("comeback").alias("comebacks"),
        F.avg("comeback").alias("comeback_rate")
    )
    return result.orderBy("deficit")


# =============================================================================
# PART 2 -- Q2: When kills and wealth disagree, which leader wins?
# =============================================================================
def part_2(spark):
    ticks = spark.read.parquet("s3a://betty/raw/ticks/").select(
        "match_id", "slot", "tick", "game_time", "net_worth", "kills"
    )
    matches = spark.read.parquet(MATCHES_PATH).select("match_id", "radiant_win")

    origins = ticks.groupBy("match_id").agg(
        F.min("game_time").alias("first_recorded_time")
    )
    origins = F.broadcast(origins)
    timed_ticks = ticks.join(origins, "match_id").withColumn(
        "elapsed_seconds", F.col("game_time") - F.col("first_recorded_time")
    )
    candidates = timed_ticks.filter(
        (F.col("elapsed_seconds") >= 1195) & (F.col("elapsed_seconds") <= 1200)
    ).filter("slot between 0 and 9")
    player_window = Window.partitionBy("match_id", "slot").orderBy(
        F.desc("game_time"), F.desc("tick")
    )
    snapshot = candidates.withColumn("row_number", F.row_number().over(player_window))
    snapshot = snapshot.filter("row_number = 1")

    team_states = snapshot.groupBy("match_id").agg(
        F.count("*").alias("players"),
        F.countDistinct("slot").alias("slots"),
        F.count("net_worth").alias("wealth_present"),
        F.count("kills").alias("kills_present"),
        F.sum(F.when(F.col("slot") < 5, F.col("net_worth"))
              .otherwise(-F.col("net_worth"))).alias("net_worth_diff"),
        F.sum(F.when(F.col("slot") < 5, F.col("kills"))
              .otherwise(-F.col("kills"))).alias("kills_diff")
    )
    team_states = team_states.filter(
        "players = 10 and slots = 10 and wealth_present = 10 and kills_present = 10"
    )

    games = team_states.join(matches, "match_id")
    games = games.filter(F.col("net_worth_diff") * F.col("kills_diff") < 0)
    wealth_wins = (
        ((F.col("net_worth_diff") > 0) & F.col("radiant_win")) |
        ((F.col("net_worth_diff") < 0) & ~F.col("radiant_win"))
    )
    games = games.withColumn("wealth_wins", wealth_wins.cast("long"))
    return games.groupBy().agg(
        F.count("*").alias("disagreement_matches"),
        F.sum("wealth_wins").alias("wealth_leader_wins"),
        F.avg("wealth_wins").alias("wealth_leader_win_rate")
    )


# =============================================================================
# PART 3 -- Q3: Lead reversals, match length, and final wealth gap.
# =============================================================================
def part_3(spark):
    ticks = spark.read.parquet("s3a://betty/raw/ticks/").select(
        "match_id", "slot", "tick", "game_time", "net_worth"
    ).filter("slot between 0 and 9")
    matches = spark.read.parquet(MATCHES_PATH).select("match_id", "duration_sec")

    # Keep each match together for aggregation and the timeline.
    ticks = ticks.repartition(256, "match_id")

    states = ticks.groupBy("match_id", "tick").agg(
        F.count("*").alias("players"),
        F.countDistinct("slot").alias("slots"),
        F.count("net_worth").alias("wealth_present"),
        F.max("game_time").alias("game_time"),
        F.sum(F.when(F.col("slot") < 5, F.col("net_worth"))
              .otherwise(-F.col("net_worth"))).alias("lead"),
        F.sum("net_worth").alias("total_wealth")
    )
    states = states.filter(
        "players = 10 and slots = 10 and wealth_present = 10 and total_wealth > 0"
    )

    match_stats = states.groupBy("match_id").agg(
        F.min("game_time").alias("first_time"),
        F.max("game_time").alias("last_time"),
        F.max_by(F.abs("lead") / F.col("total_wealth"),
                 F.struct("game_time", "tick")).alias("final_relative_gap")
    )

    time_window = Window.partitionBy("match_id").orderBy("game_time", "tick")
    lead_changes = states.filter("abs(lead) >= 1000")
    lead_changes = lead_changes.withColumn("lead_sign", F.signum("lead"))
    lead_changes = lead_changes.withColumn(
        "previous_sign", F.lag("lead_sign").over(time_window)
    )
    reversals = lead_changes.groupBy("match_id").agg(
        F.sum(F.when(
            F.col("previous_sign").isNotNull() &
            (F.col("lead_sign") != F.col("previous_sign")), 1
        ).otherwise(0)).alias("reversals")
    )

    games = match_stats.join(reversals, "match_id", "left")
    games = games.fillna({"reversals": 0})
    games = games.join(matches, "match_id")
    games = games.withColumn(
        "observed_minutes", (F.col("last_time") - F.col("first_time")) / 60
    )
    games = games.filter("observed_minutes > 0")
    games = games.withColumn(
        "reversals_per_minute", F.col("reversals") / F.col("observed_minutes")
    )
    duration_band = (
        F.when(F.col("duration_sec") < 1800, "under30min")
        .when(F.col("duration_sec") < 2400, "30to40min")
        .otherwise("40plusmin")
    )

    games = games.withColumn("duration_band", duration_band)
    result = games.groupBy("duration_band").agg(
        F.count("*").alias("matches"),
        F.avg("reversals").alias("mean_reversals"),
        F.avg("reversals_per_minute").alias("mean_reversals_per_observed_minute"),
        F.avg("final_relative_gap").alias("mean_final_relative_gap")
    )
    return result.orderBy("duration_band")


# =============================================================================
# PART 4 -- Q4: Hero wealth-rank improvement between 25% and 75% of a replay.
# =============================================================================
def part_4(spark):
    ticks = spark.read.parquet("s3a://betty/raw/ticks/").select(
        "match_id", "slot", "tick", "game_time", "hero", "net_worth"
    )
    bounds = ticks.groupBy("match_id").agg(
        F.min("game_time").alias("first_time"),
        F.max("game_time").alias("last_time")
    )
    bounds = F.broadcast(bounds)
    observations = ticks.join(bounds, "match_id")
    player_window = Window.partitionBy("match_id", "slot").orderBy(
        F.desc("game_time"), F.desc("tick")
    )

    early = observations.filter(
        F.col("game_time") <= F.col("first_time") +
        F.lit(0.25) * (F.col("last_time") - F.col("first_time"))
    )
    early = early.withColumn("row_number", F.row_number().over(player_window))
    early = early.filter("row_number = 1")

    late = observations.filter(
        F.col("game_time") <= F.col("first_time") +
        F.lit(0.75) * (F.col("last_time") - F.col("first_time"))
    )
    late = late.withColumn("row_number", F.row_number().over(player_window))
    late = late.filter("row_number = 1")

    wealth_window = Window.partitionBy("match_id").orderBy(F.desc("net_worth"))
    early_ranks = early.withColumn("rank25", F.rank().over(wealth_window)).select(
        "match_id", "slot", "hero", "rank25"
    )
    late_ranks = late.withColumn("rank75", F.rank().over(wealth_window)).select(
        "match_id", "slot", "rank75"
    )

    improvements = early_ranks.join(late_ranks, ["match_id", "slot"])
    improvements = improvements.withColumn(
        "improvement", F.col("rank25") - F.col("rank75")
    )

    result = improvements.groupBy("hero").agg(
        F.count("*").alias("appearances"),
        F.sum("improvement").alias("rank_improvement_sum"),
        F.avg("improvement").alias("mean_rank_improvement"),
        F.avg("rank25").alias("mean_rank25"),
        F.avg("rank75").alias("mean_rank75")
    )
    result = result.filter("appearances >= 100")
    return result.orderBy(F.desc("mean_rank_improvement"), "hero")


# =============================================================================
# Command-line submission, timing, persistent output, and result checks.
# =============================================================================
def main():
    parser = argparse.ArgumentParser(description="Dota 2 data verification and match analysis")
    parser.add_argument("--part", choices=["0", "q0", "1", "2", "3", "4"], required=True)
    parser.add_argument("--run", help="A new run name; existing results are never overwritten")
    parser.add_argument("--hold-ui", type=int, default=0,
                        help="Keep the driver UI open after completion (seconds)")
    args = parser.parse_args()
    if args.hold_ui < 0:
        parser.error("--hold-ui must be zero or greater")
    run_name = args.run or "part" + args.part + "-" + time.strftime("%Y%m%d-%H%M%S")

    if args.part == "0":
        part_0(run_name, args.hold_ui)
        return
    if args.part == "q0":
        q0(run_name, args.hold_ui)
        return

    question = "q" + args.part
    out = RESULTS_DIR / run_name / question
    out.mkdir(parents=True, exist_ok=False)
    (out / "source.py").write_bytes(Path(__file__).read_bytes())
    spark = build_spark(args.part, run_name)
    try:
        spark.sparkContext.setJobGroup(question, question + ": full-data analysis")
        started_utc = datetime.datetime.now(datetime.timezone.utc).isoformat()
        started = time.perf_counter()
        started_wall = time.time()
        if args.part == "1":
            result = part_1(spark)
        elif args.part == "2":
            result = part_2(spark)
        elif args.part == "3":
            result = part_3(spark)
        else:
            result = part_4(spark)

        save_plan(result, out / "plan.txt")
        target = f"s3a://betty/results/{run_name}/{question}"
        result.write.mode("error").parquet(target)
        seconds = time.perf_counter() - started
        wall_seconds = time.time() - started_wall
        clock_check = abs(wall_seconds - seconds) < 1

        # Validation reads only the small persisted analytical output.
        spark.sparkContext.setJobGroup("validation", "Validate persisted " + question)
        rows = [row.asDict() for row in spark.read.parquet(target).collect()]
        assert rows, "Analytical output is empty"
        assert all(value is not None for row in rows for value in row.values()), "Null output value"
        if question == "q1":
            assert {r["deficit"] for r in rows} == {"1-999", "1000-2999", "3000-4999", "5000+"}
            assert len(rows) == 4
            assert sum(r["matches"] for r in rows) <= EXPECTED_MATCHES
            for r in rows:
                assert 0 <= r["comebacks"] <= r["matches"]
                assert abs(r["comeback_rate"] - r["comebacks"] / r["matches"]) < 1e-10
        elif question == "q2":
            assert len(rows) == 1
            r = rows[0]
            assert 0 <= r["wealth_leader_wins"] <= r["disagreement_matches"] <= EXPECTED_MATCHES
            assert abs(r["wealth_leader_win_rate"] -
                       r["wealth_leader_wins"] / r["disagreement_matches"]) < 1e-10
        elif question == "q3":
            assert {r["duration_band"] for r in rows} == {"under30min", "30to40min", "40plusmin"}
            assert len(rows) == 3 and sum(r["matches"] for r in rows) == EXPECTED_MATCHES
            for r in rows:
                assert r["mean_reversals"] >= 0 and r["mean_reversals_per_observed_minute"] >= 0
                assert 0 <= r["mean_final_relative_gap"] <= 1
        else:
            assert len({r["hero"] for r in rows}) == len(rows)
            for r in rows:
                assert r["appearances"] >= 100 and -9 <= r["mean_rank_improvement"] <= 9
                assert 1 <= r["mean_rank25"] <= 10 and 1 <= r["mean_rank75"] <= 10
                assert abs(r["mean_rank_improvement"] -
                           r["rank_improvement_sum"] / r["appearances"]) < 1e-10

        record = {
            "run": run_name, "question": question, "source": "s3a://betty/raw",
            "output": target, "application_id": spark.sparkContext.applicationId,
            "spark_version": spark.version, "master": spark.sparkContext.master,
            "aqe": spark.conf.get("spark.sql.adaptive.enabled"),
            "shuffle_partitions": spark.conf.get("spark.sql.shuffle.partitions"),
            "match_partitions": (256 if args.part == "3" else 0),
            "broadcast_bounds": (args.part in {"1", "2", "4"}),
            "driver_memory": spark.sparkContext.getConf().get("spark.driver.memory"),
            "executor_memory": spark.sparkContext.getConf().get("spark.executor.memory"),
            "executor_cores": spark.sparkContext.getConf().get("spark.executor.cores"),
            "started_utc": started_utc, "seconds": seconds,
            "wall_clock_seconds": wall_seconds,
            "clock_difference_seconds": wall_seconds - seconds,
            "clock_check_passed": clock_check, "result_checks_passed": True,
            "result_rows": len(rows), "result": rows,
        }
        save_results(out / "result.json", record)
        assert clock_check, "Clock disagreement: exclude this timing"

        # Publish a validation marker only after checking the completed output.
        import boto3
        from botocore.config import Config
        storage = boto3.client(
            "s3", endpoint_url="http://minio:9000",
            aws_access_key_id=os.environ["MINIO_ROOT_USER"],
            aws_secret_access_key=os.environ["MINIO_ROOT_PASSWORD"],
            region_name="us-east-1", config=Config(signature_version="s3v4", s3={"addressing_style": "path"})
        )
        storage.put_object(
            Bucket="betty", Key=f"results/{run_name}/{question}/_VALIDATED.json",
            Body=json.dumps({"application_id": record["application_id"], "rows": len(rows)}).encode()
        )
        # Re-create only the small result table for terminal display.
        spark.createDataFrame(rows, result.schema).orderBy(*result.columns[:1]).show(
            min(len(rows), 200), truncate=False
        )
        print(f"PASS | {question} | {len(rows)} output rows | {seconds:.2f} seconds", flush=True)
        if args.hold_ui:
            print(f"Spark UI: {spark.sparkContext.uiWebUrl}", flush=True)
            time.sleep(args.hold_ui)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
