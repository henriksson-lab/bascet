cargo run -- --log-mode=log.txt kraken-raw \
-i=/husky/henriksson/atrandi/v6_251128_jyoti_mock_bulk/part_filtered.tirp.gz \
--out-raw=/husky/henriksson/atrandi/v6_251128_jyoti_mock_bulk/kraken_raw \
--out-matrix=/husky/henriksson/atrandi/v6_251128_jyoti_mock_bulk/kraken_mat \
--temp=/home/mahogny/github/bascet/temp \
--db=/data/henlab/kraken/standard-8 \
-@=30

exit;

#  filtered.9.tirp.gz \


cargo run align --in /husky/henriksson/atrandi/v6_251128_jyoti_mock_bulk/part_filtered.tirp.gz \
--sorted /husky/henriksson/atrandi/v6_251128_jyoti_mock_bulk/sorted.bam \
--unsorted /husky/henriksson/atrandi/v6_251128_jyoti_mock_bulk/unsorted.bam \
--temp temp \
--genome /husky/henriksson/atrandi/bt2/human_phi_xantham/all.fa \
--aligner bowtie2



exit;

mkfifo /home/mahogny/github/bascet/temp/fifo_r1.fq
#mkfifo /home/mahogny/github/bascet/temp/fifo_r2.fq

zcat /husky/henriksson/atrandi/test3/out.fq.gz > /home/mahogny/github/bascet/temp/fifo_r1.fq
zcat /husky/henriksson/atrandi/test3/out.fq.gz > /home/mahogny/github/bascet/temp/fifo_r2.fq

bowtie2 \
-x /husky/henriksson/atrandi/bt2/human_phi_xantham/all.fa \
--very-sensitive-local \
--threads=40 \
--reorder \
-1 /husky/henriksson/atrandi/test3/out.fq.gz \
-2 /husky/henriksson/atrandi/test3/out.fq.gz





bowtie2 \
-x /husky/henriksson/atrandi/bt2/human_phi_xantham/all.fa \
--very-sensitive-local \
-U /home/mahogny/github/bascet/temp/fifo_r1.fq



bowtie2 \
-x /husky/henriksson/atrandi/bt2/human_phi_xantham/all.fa \
--very-sensitive-local \
-1 /home/mahogny/github/bascet/temp/fifo_r1.fq \
-2 /home/mahogny/github/bascet/temp/fifo_r2.fq


mkfifo pipe; zcat reads.fq.gz > pipe & bowtie2 -x index -U pipe -S output.sam


mkfifo /home/mahogny/github/bascet/temp/fifo_r1.fq
mkfifo /home/mahogny/github/bascet/temp/fifo_r2.fq
zcat /husky/henriksson/atrandi/test3/out.fq.gz > /home/mahogny/github/bascet/temp/fifo_r1.fq & zcat /husky/henriksson/atrandi/test3/out.fq.gz > /home/mahogny/github/bascet/temp/fifo_r2.fq & bowtie2 \
-x /husky/henriksson/atrandi/bt2/human_phi_xantham/all.fa \
--very-sensitive-local \
--threads=40 \
--reorder \
-1 /home/mahogny/github/bascet/temp/fifo_r1.fq \
-2 /home/mahogny/github/bascet/temp/fifo_r2.fq

