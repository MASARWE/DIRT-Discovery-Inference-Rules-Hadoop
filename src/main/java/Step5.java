import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Partitioner;
import org.apache.hadoop.mapreduce.Reducer;
import java.io.IOException;

import org.apache.hadoop.io.Text;

public class Step5 {

    public static class MapperClass extends Mapper<LongWritable, Text, Text, Text> {
        @Override
        protected void map(LongWritable key, Text value, Context context) throws IOException, InterruptedException {
            // INPUT: path, slot, w \t mi
            // OUTPUT: path              value :  word, slot_type(X/Y), mi
            String[] line = value.toString().split("\t");
            String[] parts = line[0].split(",");
            String path = parts[0];
            String slot = parts[1];
            String word = parts[2];

            String mi = line[1].trim();
            double miVal;
            try {
                miVal = Double.parseDouble(mi);
            } catch (NumberFormatException e) {
                return;
            }
            // Keep only positive MI features (recommended for DIRT) to reduce noise and avoid negative sums
            if (!(miVal > 0.0) || Double.isNaN(miVal) || Double.isInfinite(miVal)) {
                return;
            }

            context.write(new Text(path), new Text(word + "," + get_slot_type(slot) + "," + mi));
            // OUTPUT: path \t word, X/y ,mi()
        }

        private String get_slot_type(String slot) {
            // In our extraction, X corresponds to the SUBJECT slot (nsubj/csubj),
            // and Y corresponds to the OBJECT/OTHER slot (dobj/iobj/pobj/...)
            String s = slot == null ? "" : slot.toLowerCase();
            if (s.contains("subj")) {
                return "X";
            }
            return "Y";
        }

    }

    public static class ReducerClass extends Reducer<Text, Text, Text, Text> {
        @Override
        public void reduce(Text key, Iterable<Text> values, Context context) throws IOException, InterruptedException {
            String str = "";
            try {
                // key => path
                // value =>[word , slot , mi () .....]
                for (Text val : values)
                    str = str + val.toString() + "#";
                //Output :
                //KEY => path
                //VALUE => word1,slot1,mi1#word2,slot2,mi2#...wordn,slotn,min#
                if (str.isEmpty()) {
                    return;
                }
                context.write(key, new Text(str.substring(0, str.length() - 1)));
            } catch (Exception e) {
                e.printStackTrace();
            }
        }
    }

    public static class PartitionerClass extends Partitioner<Text, Text> {
        @Override
        public int getPartition(Text key, Text value, int numPartitions) {
            return Math.abs(((key.toString().hashCode()) % numPartitions));
        }
    }

}
