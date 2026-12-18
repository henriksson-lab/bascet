
cargo run -- --log-mode=log.txt --log-level=info debarcode --temp=temp --threads=10 --memory=40GB \
--r1=/husky/henriksson/atrandi/v8_crash/sub10/sub10_S1_L001_R1_001.fastq.gz \
--r2=/husky/henriksson/atrandi/v8_crash/sub10/sub10_S1_L001_R2_001.fastq.gz \
--out=/husky/henriksson/atrandi/v8_crash/sub10/out.tirp.gz \
atrandi-wgs


exit;


cargo run -- --log-mode=log.txt --log-level=info debarcode --temp=temp --threads=6 --memory=10GB \
--r1=/husky/henriksson/atrandi/v8_crash/sub1/sub_S1_L001_R1_001.fastq.gz \
--r2=/husky/henriksson/atrandi/v8_crash/sub1/sub_S1_L001_R2_001.fastq.gz \
--out=/husky/henriksson/atrandi/v8_crash/sub1/out.tirp.gz \
atrandi-wgs

exit;


cargo run -- --log-mode=log.txt --log-level=info debarcode --temp=temp --threads=6 --memory=3GB \
--r1=/husky/henriksson/atrandi/v8_crash/sub10/sub10_S1_L001_R1_001.fastq.gz \
--r2=/husky/henriksson/atrandi/v8_crash/sub10/sub10_S1_L001_R2_001.fastq.gz \
--out=/husky/henriksson/atrandi/v8_crash/sub10/out.tirp.gz \
atrandi-wgs

exit;

cargo run -- --log-mode=log.txt --log-level=info debarcode --temp=temp --threads=20 --memory=10GB \
--r1=/husky/henriksson/atrandi/rawdata/cleanbar_longread/part.fastq.gz \
--out=/husky/henriksson/atrandi/rawdata/cleanbar_longread/filtered.tirp.gz \
atrandi-wgslr



#compression is a bottleneck here
cargo run --release -- --log-mode=log.txt --log-level=info debarcode --temp=temp  --memory=10GB --countof-threads-read=5 --countof-threads-compress=20 --countof-threads-debarcode=10 \
--r1=/husky/henriksson/atrandi/rawdata/cleanbar_longread/part.fastq.gz \
--out=/husky/henriksson/atrandi/rawdata/cleanbar_longread/filtered.tirp.gz \
atrandi-wgslr



cargo run --release -- --log-mode=log.txt --log-level=info debarcode --temp=temp  --memory=30GB --countof-threads-read=10 --countof-threads-compress=20 --countof-threads-debarcode=10 \
--r1=/husky/henriksson/atrandi/rawdata/cleanbar_longread/SRR31758484.fastq.gz \
--out=temp/foo.tirp.gz \
atrandi-wgslr





#--r1=/husky/henriksson/atrandi/rawdata/cleanbar_longread/SRR31758484.fastq.gz \

zcat /husky/henriksson/atrandi/rawdata/cleanbar_longread/SRR31758484.fastq.gz | wc -l


#default
#2026-02-08T18:01:53.233667Z  INFO countof_threads_read=3
#2026-02-08T18:01:53.233682Z  INFO countof_threads_debarcode=6
#2026-02-08T18:01:53.233695Z  INFO countof_threads_sort=6
#2026-02-08T18:01:53.233709Z  INFO countof_threads_write=1
#2026-02-08T18:01:53.233723Z  INFO countof_threads_compress=4




################## 10x


mkdir temp
cargo run -- --log-mode=log.txt --log-level=info debarcode --temp=temp --threads=10 --memory=40GB \
--r1=/corgi/cellbuster/bigb/samples.rna/P24051_1001/P24051_1001_S1_L001_R1_001.fastq.gz \
--r2=/corgi/cellbuster/bigb/samples.rna/P24051_1001/P24051_1001_S1_L001_R2_001.fastq.gz \
--out=/somewhere/out.tirp.gz \
tenx







############3 chaitra hard one

mkdir /husky/henriksson/atrandi/rawdata/260417_chaitra_feces1/temp

cargo run --profile profiling -p bascet-cli -- \
    --log-mode=log.txt \
    --log-level=info \
    debarcode \
    --temp=/husky/henriksson/atrandi/rawdata/260417_chaitra_feces1/temp \
    --threads=20 \
    --memory=20GB \
    --r1=/husky/henriksson/atrandi/rawdata/260417_chaitra_feces1/filtered/chaitra1_R1_001.fastq.gz \
    --r2=/husky/henriksson/atrandi/rawdata/260417_chaitra_feces1/filtered/chaitra1_R2_001.fastq.gz \
    --out=/husky/henriksson/atrandi/rawdata/260417_chaitra_feces1/filtered/chaitra1.sample20M.autocompress.tirp.gz \
    atrandi-wgs
