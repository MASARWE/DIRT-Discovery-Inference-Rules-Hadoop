import java.io.BufferedReader;
import java.io.BufferedWriter;
import java.io.File;
import java.io.FileReader;
import java.io.FileWriter;
import java.io.IOException;

import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Partitioner;
import org.apache.hadoop.mapreduce.Reducer;


public class Step2 {
    /// WE HAVE |* SLOT *|
    /// STEP2 =>
    /// WE WANT TO CALCULATE :- |P SLOT *|
    ///

    public static class MapperClass extends Mapper<LongWritable, Text, Text, Text> {
        /// STEP2 MAPPER =>
        /// INPUT => PATH , SLOT , WORD , COUNT (P , SLOT , W), X_WORD , Y_WORD  \T|* , SLOT , *|
        /// OUTPUT => KEY = PATH , SLOT , *        VALUE = PATH  , SLOT , W , COUNT , X_WORD , Y_WORD , |* , SLOT , *|
        ///

        @Override
        protected void map(LongWritable key, Text value, Context context)
                throws IOException, InterruptedException { // p ,slot ,word ,count , x,y \t |* slot *|
            String[] parts = value.toString().split("\t");
            String slot = parts[0];
            String[] slotParts = slot.split(",");
            String slot_kstar = parts[1];
            context.write(new Text(slotParts[0] + "," + slotParts[1] + "*"), new Text(slot + "," + slot_kstar));            // KEY = p,slot,*
                                                                                                       
        }
    }

    /// STEP2 REDUCER =>
    /// INPUT => KEY = PATH , SLOT , *        VALUE = [ PATH  , SLOT , W , COUNT , X_WORD , Y_WORD , |* , SLOT , *| , ...]
    /// OUTPUT => KEY = PATH , SLOT , W , COUNT , X_WORD , Y_WORD  ,|* , SLOT , *|       VALUE = |P , SLOT , *|
    public static class ReducerClass extends Reducer<Text, Text, Text, Text> {
        
       @Override
    protected void reduce(Text key, Iterable<Text> values, Context context)
            throws IOException, InterruptedException {

        long sum = 0;

        File tmp = File.createTempFile("step2-values-", ".txt");
        try (BufferedWriter bw = new BufferedWriter(new FileWriter(tmp))) {
            for (Text val : values) {
                String s = val.toString();
                bw.write(s);
                bw.newLine();

                // s format: p,slot,w,count,x,y,starSlotStar
                long c = Long.parseLong(s.split(",")[3].trim());
                sum += c;
            }
        }

        try (BufferedReader br = new BufferedReader(new FileReader(tmp))) {
            String line;
            while ((line = br.readLine()) != null) {
                context.write(new Text(line), new Text(Long.toString(sum)));
            }
        } finally {
            if (!tmp.delete()) tmp.deleteOnExit();
        }
    }
    }

    public static class PartitionerClass extends Partitioner<Text, Text> {

        @Override
        public int getPartition(Text key, Text value, int numPartitions) {
            return Math.abs(((key.toString().split(",")[1].hashCode() % numPartitions)));
        }
    }

}
