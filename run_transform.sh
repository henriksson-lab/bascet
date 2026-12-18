
#cargo run -- --log-path=log.txt transform -i=/husky/henriksson/atrandi/v6_251128_jyoti_mock_bulk/filtered.9.tirp.gz -o /husky/henriksson/atrandi/v6_251128_jyoti_mock_bulk/asfq.9.R1.fq.gz

cargo run -- --log-mode=log.txt align \
-i=/husky/henriksson/atrandi/v6_251128_jyoti_mock_bulk/filtered.9.tirp.gz \
-u=/husky/henriksson/atrandi/v6_251128_jyoti_mock_bulk/unsorted.9.bam \
-s=/husky/henriksson/atrandi/v6_251128_jyoti_mock_bulk/sorted.9.bam \
--temp=/home/mahogny/github/bascet/temp \
-g=/husky/henriksson/atrandi/bwa_ref/atcc/ref10_xp.fa \
-@=30 --numof-threads-writebam=2 \
--aligner=BWA

--numof-threads-writebam

exit;

-g=/husky/henriksson/atrandi/bwa_ref/combo_hx/all.fa.gz \



#-i=/husky/henriksson/atrandi/v6_251128_jyoti_mock_bulk/filtered.9.tirp.gz \
#-i=/husky/henriksson/atrandi/v6_251128_jyoti_mock_bulk/part_filtered.tirp.gz \
# /husky/henriksson/atrandi/bwa_ref/combo_hx



exit;



cargo run -- --log-path=log.txt align \
-i=/husky/henriksson/atrandi/v6_260116_mock_pta/filtered.9.tirp.gz \
-u=/husky/henriksson/atrandi/v6_260116_mock_pta/unsorted.9.bam \
-s=/husky/henriksson/atrandi/v6_260116_mock_pta/sorted.9.bam \
--temp=/home/mahogny/github/bascet/temp \
-g=/husky/henriksson/atrandi/bwa_ref/combo_hx/all.fa.gz \
-@=30 \
--aligner=BWA



exit;



# -- --log-path=log.txt
cargo run transform \
-i /husky/henriksson/atrandi/test3/filtered.1.tirp.gz \
-o /husky/henriksson/atrandi/test3/out.fq.gz


cargo run transform \
-i /husky/henriksson/atrandi/v7_260116_mock_pta/skesa.10.zip  \
-o /husky/henriksson/atrandi/test3/out.fq.gz


##############


cargo run transform \
-i /husky/henriksson/atrandi/v8_wgs_mock4_mda/skesa.1.zip \
-o /husky/henriksson/atrandi/v8_wgs_mock4_mda/tryasm/out.1.fq.gz

