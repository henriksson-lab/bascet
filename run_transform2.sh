

cargo run -- --log-mode=log.txt align \
-i=/husky/henriksson/atrandi/v6_260116_mock_pta/filtered.9.tirp.gz \
-u=/husky/henriksson/atrandi/v6_260116_mock_pta/unsorted.9.bam \
-s=/husky/henriksson/atrandi/v6_260116_mock_pta/sorted.9.bam \
--temp=/home/mahogny/github/bascet/temp \
-g=/husky/henriksson/atrandi/bwa_ref/atcc/ref10_xp.fa \
-@=30 \
--aligner=BWA


exit;


