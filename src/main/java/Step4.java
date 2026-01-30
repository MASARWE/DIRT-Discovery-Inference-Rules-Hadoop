import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Partitioner;
import org.apache.hadoop.mapreduce.Reducer;
import java.io.IOException;

import org.apache.hadoop.io.Text;


public class Step4 {

    //input => p, slot, w, |p,slot,w|   , x, y, |*,slotY,*|, |p,slot,*| |*,slot,w|
    //output => p, slot, w    mi(p,slot,w)
    public static class MapperClass extends Mapper<LongWritable, Text, Text, Text> {
        @Override
        public void map(LongWritable key, Text value, Context context) throws IOException, InterruptedException {
            try { // p, slot, w, count, x, y, |*,slotY,*|, |p,slot,*| |*,slot,w|
                System.err.println("INPUT ==>   Mapping Key: " + key.toString() + " Value: " + value.toString());
                String[] parts = value.toString().split("\t");
                Text out_key = new Text();
                Text out_value = new Text();
                String pkey = parts[0];
                String kstar_slot_w = parts[1];
                String[] key_split = pkey.split(",");
                // get all counts needed for mi calculation
                double pSlotWord = Double.parseDouble(key_split[3]);
                double starSlotStar = Double.parseDouble(key_split[6]);
                double pSlotStar = Double.parseDouble(key_split[7]);
                double dkstar_slot_w = Double.parseDouble(kstar_slot_w);

                String mi = calculate_mi(pSlotWord, starSlotStar, pSlotStar, dkstar_slot_w);
                out_key.set(key_split[0] + "," + key_split[1] + "," + key_split[2]);// p, slot, w
                out_value.set(mi);// mi

                System.err.println("OUTPUT ==>  Writing Key: " + out_key.toString() + " Value: " + out_value.toString());
                context.write(out_key, out_value);// (p, slot, w) (mi)

            } catch (Exception e) {
                e.printStackTrace();
            }
        }

        private String calculate_mi(double f_p_slot_w,
                                   double f_star_slot_star,
                                   double f_p_slot_star,
                                   double f_star_slot_w) {
            // MI(p,slot,w) = log( f(p,slot,w) * f(*,slot,*) / ( f(p,slot,*) * f(*,slot,w) ) )
            // Add tiny smoothing to avoid log(0) / division by 0.
            final double eps = 1e-10;
            double num = (f_p_slot_w + eps) * (f_star_slot_star + eps);
            double den = (f_p_slot_star + eps) * (f_star_slot_w + eps);
            return String.valueOf(Math.log(num / den));
        }
    }
	public static class ReducerClass extends Reducer<Text, Text, Text, Text> {	
		@Override
		public void reduce(Text key, Iterable<Text> values, Context context) throws IOException, InterruptedException {		// p, w, slot			mi(p,slot,w)
			double sum = 0;
            System.err.println("STEP 4 REDUCER");
            System.err.println("Reducing Key: " + key.toString() + " Values: " + values);
			try {
				for(Text val: values) { // sun the mi values
					sum = Double.parseDouble(val.toString());
				}
				System.err.println("Writing Key: " + key.toString() + " Value: " + sum);	
				context.write(new Text(key), new Text("" + sum));	//	p,	slot,	w			mi(p,slot,w)
			}
			catch (Exception e) {
				e.printStackTrace();
			}	
		}
	}
    public static class Combiner extends Reducer<Text, Text, Text, Text> {
        @Override
        protected void reduce(Text key, Iterable<Text> values, Context context)
                throws IOException, InterruptedException {
            int count = 0;
            try {
                for (Text txt : values) {
                    count += Integer.parseInt(txt.toString());
                }
                context.write(key, new Text(String.valueOf(count)));
            } catch (Exception e) {
                e.printStackTrace();
            }
        }
    }

    public static class PartitionerClass extends Partitioner<Text, Text> {

        @Override
        public int getPartition(Text key, Text value, int numPartitions) {
            return Math.abs(((key.toString().split(",")[0].hashCode() % numPartitions)));
        }
    }

}
