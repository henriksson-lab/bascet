


# cargo run --release -- --log-mode=log.txt --log-level=info debarcode --temp=temp  --memory=30GB --countof-threads-read=10 --countof-threads-compress=20 --countof-threads-debarcode=10 \


# cargo run --release -- --log-mode=log.txt --log-level=info debarcode --temp=temp  --memory=100GB --countof-threads-read=10 --countof-threads-compress=20 --countof-threads-debarcode=10 \

 cargo run --release -- --log-mode=log.txt --log-level=debug debarcode --temp=temp  --memory=100GB --countof-threads-read=10 --countof-threads-compress=20 --countof-threads-debarcode=10 \
--r1=/husky/fromsequencer/250611_scinfluenza/20250605_LH00352_0048_B22TL2FLT4_lane7_8/fastq/UDI_Plate_WT_29_S43_L007_R1_001.fastq.gz \
--r2=/husky/fromsequencer/250611_scinfluenza/20250605_LH00352_0048_B22TL2FLT4_lane7_8/fastq/UDI_Plate_WT_29_S43_L007_R2_001.fastq.gz \
--out=parse_temp/foo.tirp.gz \
--hist=parse_temp/foo.hist \
parse-bio --subchemistry=WT3
