import java.io.IOException;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;

public class Task5Mapper extends Mapper<LongWritable, Text, Text, Text> {

    private Text outKey = new Text();
    private Text outVal = new Text();

    @Override
    protected void map(LongWritable key, Text value, Context context)
            throws IOException, InterruptedException {

        String line = value.toString();
        if (line.startsWith("Inspection ID")) {
            return;
        }

        String[] parts = line.split(",", 9);
        if (parts.length < 8) {
            return;
        }

        String id = parts[0].trim();
        String dba = parts[1].trim();
        String address = parts[4].trim();
        String date = parts[5].trim();   // MM/DD/YYYY
        String result = parts[7].trim();

        if (dba.isEmpty() || address.isEmpty() || date.isEmpty() || id.isEmpty()) {
            return;
        }

        String keyOut = dba + " | " + address;
        String valOut = date + "|" + id + "|" + result;

        outKey.set(keyOut);
        outVal.set(valOut);
        context.write(outKey, outVal);
    }
}
