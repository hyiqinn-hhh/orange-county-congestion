# Dashboard access and demonstration

**[Open the public dashboard](https://pems-dashboard-1084079561709.us-central1.run.app/)**

The dashboard is public. Visitors do not need a Google account, a Google Cloud project or a repository invitation. If the service has scaled to zero, allow the first page load to finish. Refresh the page if an older error page remains cached.

## Historical results

The Rankings tab shows 321 eligible sections. Imperial1 on westbound SR-91 leads the recurrence ranking with episodes on 845 of 877 eligible weekdays, or 96.4%, and 220.8 episode minutes per eligible weekday.

Open **Analysis queries**, then select **Where should investigation begin?** The result includes Imperial1 and the message **Result checked: All ranking cohort and metric values agree with Spark gold**. Query results and checks come from the completed full-history analysis.

## Streaming demonstration

Open **Live closure context**. The collection-age caption indicates when the displayed snapshot was collected. Expand **Collection and processing status** to inspect the polling outcome. The collector retrieves closure reports on a five-minute schedule, and the dashboard refreshes cloud context while the page is open.

The closure-location join supplies current spatial context for historical monitored sections. It does not establish that a current closure caused congestion in the 2022–2025 archive. Planned work windows do not confirm that work is active.

## Deployment availability

Cloud Run uses zero minimum instances and a one-instance maximum. The small collector is scheduled to stop on December 12, 2026 at 00:30 Central. Its stop does not stop the historical dashboard, but the collection-age display will then increase until collection resumes. The account remains a Free Trial account, currently ending December 29, 2026. Hosted availability depends on the trial and available credit.

The submitted ZIP includes the presentation and an approximately 11-minute 33-second recording. Saved query outputs, the executed EDA notebook and local application code remain available in the repository independently of cloud hosting.
