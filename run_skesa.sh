

cargo run mapcell \
-i /husky/henriksson/atrandi/test3/filtered.1.tirp.gz \
-t temp \
-o /husky/henriksson/atrandi/test3/out.zip \
-s _skesa



exit;



skesa --reads out.fq.gz --contigs skesa2.fa --min_contig 50 --min_count 1 --fraction 0.01




Options:
  -i <PATH_IN>                                     
  -t <PATH_TMP>                                    [default: temp]
  -o <PATH_OUT>                                    
  -s <PATH_SCRIPT>                                 
      --show-script-output                         
      --show-presets                               
      --keep-files                                 
  -@ <NUM_THREADS_TOTAL>                           
      --num-threads-read <NUM_THREADS_READ>        
      --num-threads-write <NUM_THREADS_WRITE>      
      --num-threads-mapcell <NUM_THREADS_MAPCELL>  
  -h, --help                                       Print help
