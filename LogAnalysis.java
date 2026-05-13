import java.io.IOException;
import java.text.SimpleDateFormat;
import java.util.Date;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;

import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;

import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

public class LogAnalysis {

    public static class LogMapper
            extends Mapper<LongWritable, Text,
            Text, IntWritable> {

        Text ip = new Text();
        IntWritable durationValue =
                new IntWritable();

        public void map(LongWritable key,
                        Text value,
                        Context context)
                throws IOException,
                InterruptedException {

            try {

                String line = value.toString();

                String[] fields = line.split(",");

                String userIP = fields[1];

                String loginTime = fields[5];

                String logoutTime = fields[7];

                SimpleDateFormat sdf =
                        new SimpleDateFormat(
                                "MM/dd/yyyy HH:mm");

                Date login = sdf.parse(loginTime);

                Date logout = sdf.parse(logoutTime);

                long diff =
                        logout.getTime()
                                - login.getTime();

                int minutes =
                        (int)(diff / (1000 * 60));

                ip.set(userIP);

                durationValue.set(minutes);

                context.write(ip, durationValue);

            } catch(Exception e) {

            }
        }
    }

    public static class LogReducer
            extends Reducer<Text,
            IntWritable,
            Text,
            IntWritable> {

        public void reduce(Text key,
                           Iterable<IntWritable> values,
                           Context context)
                throws IOException,
                InterruptedException {

            int total = 0;

            for(IntWritable val : values) {
                total += val.get();
            }

            context.write(key,
                    new IntWritable(total));
        }
    }

    public static void main(String[] args)
            throws Exception {

        Configuration conf =
                new Configuration();

        Job job =
                Job.getInstance(conf,
                        "Log Analysis");

        job.setJarByClass(
                LogAnalysis.class);

        job.setMapperClass(
                LogMapper.class);

        job.setReducerClass(
                LogReducer.class);

        job.setOutputKeyClass(
                Text.class);

        job.setOutputValueClass(
                IntWritable.class);

        FileInputFormat.addInputPath(
                job,
                new Path(args[0]));

        FileOutputFormat.setOutputPath(
                job,
                new Path(args[1]));

        System.exit(
                job.waitForCompletion(true)
                        ? 0 : 1);
    }
}