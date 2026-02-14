import java.io.IOException;
import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;

public class Task1Mapper extends Mapper<LongWritable, Text, Text, IntWritable> {

    private static final IntWritable ONE = new IntWritable(1);
    private Text outKey = new Text();

    @Override
    protected void map(LongWritable key, Text value, Context context)
            throws IOException, InterruptedException {

        String line = value.toString();
        if (line.startsWith("Inspection ID")) {
            return; // skip header
        }

        // food.csv: 0:ID,1:DBA,2:Facility Type,3:Risk,4:Address,5:Date,6:Type,7:Result,8:Violations
        String[] parts = line.split(",", 9);
        if (parts.length < 3) {
            return;
        }

        String facility = parts[2].trim();
        if (facility.isEmpty()) {
            facility = "Unknown";
        }

        outKey.set(facility);
        context.write(outKey, ONE);
    }
}

