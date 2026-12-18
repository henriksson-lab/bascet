


#export KMER_SIZE="31"
#export MAX_READS="100000"
#cargo run mapcell -s=_minhash_fq  -i=/husky/henriksson/atrandi/v7_260116_mock_pta/filtered.1.tirp.gz -t temp -o /husky/henriksson/atrandi/v7_260116_mock_pta/minhash.1.zip



#cargo run detect-kmer-fq -i=/husky/henriksson/atrandi/v7_260116_mock_pta/filtered.1.tirp.gz -o /husky/henriksson/atrandi/v7_260116_mock_pta/minhash.1.h5  -f /husky/henriksson/atrandi/v7_260116_mock_pta/list_kmer.txt

##########


mkdir -p logs
BASCET_LOGFILE=logs/Zmap__minhash_fq.0.log
BASCET_TEMPDIR=./temp/file18762f2558dbb1/0
mkdir -p ./temp/file18762f2558dbb1/0
export KMER_SIZE="31"
export MAX_READS="100000"
files_in=("/husky/henriksson/atrandi/v8_wgs_mock4_mda/filtered_nohost.1.tirp.gz")
files_out=("/husky/henriksson/atrandi/v8_wgs_mock4_mda/minhash.1.zip")
if [ -f ${files_out[0]} ]; then
  echo "Skipping job as the output exists already"
  exit 0
fi
cargo run -- --log-mode=$BASCET_LOGFILE --log-level=info mapcell -t=$BASCET_TEMPDIR -i=${files_in[0]} -o=${files_out[0]} -s=_minhash_fq




