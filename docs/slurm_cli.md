# Slurm CLI cheatsheet

I recommend TLDR, for a quick review to the flags

```bash
squeue -u $USER            # what's queued or running
scancel <jobid>            # cancel a job
sinfo                      # state of nodes and partitions
scontrol show job <id>     # full detail of one job
sacct -j <id> --format=JobID,State,Elapsed,MaxRSS   # what a finished job used
sbatch --test-only job.sh  # validates the script and estimates start time, without running it
```
