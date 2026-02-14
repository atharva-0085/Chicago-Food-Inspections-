import java.io.IOException;
import java.text.ParseException;
import java.text.SimpleDateFormat;
import java.util.*;

import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Reducer;

public class Task5Reducer extends Reducer<Text, Text, Text, Text> {

    private static final SimpleDateFormat sdf = new SimpleDateFormat("MM/dd/yyyy");

    private long bucket0to7 = 0;
    private long bucket8to30 = 0;
    private long bucket31to90 = 0;
    private long bucket90plus = 0;
    private long bucketNoRecovery = 0;

    private long totalFails = 0;
    private long recoveredFails = 0;
    private long sumDays = 0;
    private List<Integer> allDays = new ArrayList<Integer>();

    private static class Record {
        Date date;
        String id;
        String result;

        Record(Date d, String i, String r) {
            this.date = d;
            this.id = i;
            this.result = r;
        }
    }

    @Override
    protected void reduce(Text key, Iterable<Text> values, Context context)
            throws IOException, InterruptedException {

        List<Record> inspections = new ArrayList<Record>();

        for (Text v : values) {
            String[] parts = v.toString().split("\\|", 3);
            if (parts.length < 3) continue;
            try {
                Date d = sdf.parse(parts[0].trim());
                inspections.add(new Record(d, parts[1].trim(), parts[2].trim()));
            } catch (ParseException e) {
                // skip bad date
            }
        }

        if (inspections.isEmpty()) return;

        Collections.sort(inspections, new Comparator<Record>() {
            @Override
            public int compare(Record a, Record b) {
                int cmp = a.date.compareTo(b.date);
                if (cmp != 0) return cmp;
                return a.id.compareTo(b.id);
            }
        });

        LinkedList<Date> openFails = new LinkedList<Date>();

        for (Record rec : inspections) {
            String r = rec.result;
            if ("Fail".equals(r)) {
                openFails.add(rec.date);
            } else if ("Pass".equals(r) || "Pass w/ Conditions".equals(r)) {
                if (!openFails.isEmpty()) {
                    Date failDate = openFails.removeFirst();
                    handleRecovery(failDate, rec.date);
                }
            }
        }

        while (!openFails.isEmpty()) {
            openFails.removeFirst();
            handleNoRecovery();
        }
    }

    private void handleRecovery(Date failDate, Date passDate) {
        totalFails++;
        recoveredFails++;

        long diffMillis = passDate.getTime() - failDate.getTime();
        int days = (int) (diffMillis / (1000L * 60L * 60L * 24L));
        if (days < 0) days = 0;

        sumDays += days;
        allDays.add(days);

        if (days <= 7)       bucket0to7++;
        else if (days <= 30) bucket8to30++;
        else if (days <= 90) bucket31to90++;
        else                 bucket90plus++;
    }

    private void handleNoRecovery() {
        totalFails++;
        bucketNoRecovery++;
    }

    @Override
    protected void cleanup(Context context)
            throws IOException, InterruptedException {

        double avgDays = 0.0;
        if (recoveredFails > 0) {
            avgDays = (double) sumDays / recoveredFails;
        }

        double medianDays = 0.0;
        if (!allDays.isEmpty()) {
            Collections.sort(allDays);
            int n = allDays.size();
            if (n % 2 == 1) {
                medianDays = allDays.get(n / 2);
            } else {
                medianDays = (allDays.get(n / 2 - 1) + allDays.get(n / 2)) / 2.0;
            }
        }

        double p0to7    = pct(bucket0to7, totalFails);
        double p8to30   = pct(bucket8to30, totalFails);
        double p31to90  = pct(bucket31to90, totalFails);
        double p90plus  = pct(bucket90plus, totalFails);
        double pNoRec   = pct(bucketNoRecovery, totalFails);

        context.write(new Text("=== TIME-TO-COMPLIANCE AFTER FAILURE ==="), new Text(""));
        context.write(new Text("0-7 days"),
                new Text(String.format("%d failures (%.1f%%)", bucket0to7, p0to7)));
        context.write(new Text("8-30 days"),
                new Text(String.format("%d failures (%.1f%%)", bucket8to30, p8to30)));
        context.write(new Text("31-90 days"),
                new Text(String.format("%d failures (%.1f%%)", bucket31to90, p31to90)));
        context.write(new Text(">90 days"),
                new Text(String.format("%d failures (%.1f%%)", bucket90plus, p90plus)));
        context.write(new Text("No Recovery"),
                new Text(String.format("%d failures (%.1f%%)", bucketNoRecovery, pNoRec)));
        context.write(new Text("Total Failed Inspections"),
                new Text(String.valueOf(totalFails)));
        context.write(new Text("Average Days"),
                new Text(String.format("%.1f", avgDays)));
        context.write(new Text("Median Days"),
                new Text(String.format("%.1f", medianDays)));
    }

    private double pct(long part, long total) {
        if (total == 0) return 0.0;
        return 100.0 * part / total;
    }
}
