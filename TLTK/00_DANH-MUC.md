# Danh mục tài liệu tham khảo (TLTK)

Đề tài: Pipeline streaming phát hiện bất thường và dự báo ngắn hạn PM2.5 tại Hà Nội và TP.HCM (Kafka + Spark Structured Streaming, dữ liệu OpenAQ).
Tải ngày 01/12/2026 (31 bài). Tất cả là bản truy cập mở; tiêu đề và tác giả đã đối chiếu với trang đầu từng PDF.

## A. Nền tảng xử lý luồng (Kafka, Spark, event time, watermark, exactly-once)
| File | Tài liệu | Dùng cho phần |
|---|---|---|
| A01 | Armbrust et al. (2018). Structured Streaming: A Declarative API for Real-Time Applications in Apache Spark. SIGMOD. | Event time, watermark, checkpoint, exactly-once của Spark |
| A02 | Kreps, Narkhede, Rao (2011). Kafka: a Distributed Messaging System for Log Processing. NetDB. | Kiến trúc Kafka, partition, offset |
| A03 | Akidau et al. (2015). The Dataflow Model. PVLDB 8(12). | Lý thuyết dữ liệu trễ, sai thứ tự, windowing |
| A04 | Zaharia et al. (2013). Discretized Streams: Fault-Tolerant Streaming Computation at Scale. SOSP. | Micro-batch, khôi phục lỗi |
| A05 | Karimov et al. (2018). Benchmarking Distributed Stream Data Processing Systems. ICDE (arXiv:1802.08496). | Cách đo throughput, độ trễ end-to-end |
| A06 | Wang et al. (2021). Consistency and Completeness: Rethinking Distributed Stream Processing in Apache Kafka. SIGMOD. | Không mất, không trùng bản ghi |

## B. Hệ thống streaming cho giám sát môi trường / chất lượng không khí
| File | Tài liệu | Dùng cho phần |
|---|---|---|
| B01 | Akanbi (2021). ESTemd: A Distributed Processing Framework for Environmental Monitoring based on Apache Kafka Streaming Engine (arXiv:2104.01082). | Công trình liên quan: Kafka cho dữ liệu môi trường |
| B02 | Sserunjogi et al. (2025). Design and Evaluation of a Scalable Data Pipeline for AI-Driven Air Quality Monitoring in Low-Resource Settings (arXiv:2508.14451). | Pipeline AirQo: Kafka, kiểm soát chất lượng dữ liệu cảm biến |
| B03 | Kumar, Chandra, Agarwal (2024). Rule based Complex Event Processing for an Air Quality Monitoring System in Smart City (arXiv:2403.14701). | Phát hiện sự kiện bằng luật trên luồng |

## C. Phát hiện bất thường và chất lượng dữ liệu cảm biến
| File | Tài liệu | Dùng cho phần |
|---|---|---|
| C01 | Blázquez-García et al. (2020). A review on outlier/anomaly detection in time series data (arXiv:2002.04236). | Phân loại bất thường chuỗi thời gian |
| C02 | Braei & Wagner (2020). Anomaly Detection in Univariate Time-series: A Survey on the State-of-the-Art (arXiv:2004.00433). | So sánh phương pháp thống kê và học máy |
| C03 | Teh, Kempa-Liehr, Wang (2020). Sensor data quality: a systematic review. Journal of Big Data 7:11. | Phân loại lỗi dữ liệu cảm biến (nhảy vọt, đứng yên, mất tín hiệu) |
| C04 | Leys et al. (2013). Detecting outliers: Do not use standard deviation around the mean, use absolute deviation around the median. J. Exp. Soc. Psychol. | Cơ sở của robust z-score (median/MAD) |
| C05 | Concas et al. (2019). Low-Cost Outdoor Air Quality Monitoring and Sensor Calibration: A Survey and Critical Analysis (arXiv:1912.06384). | Các kiểu lỗi cảm biến giá rẻ |
| C06 | Illson & Barkjohn (2026). A tuneable framework for outlier detection in PM2.5 air sensor networks during wildland fire smoke events. EGUsphere (preprint, đang bình duyệt). | Đối chiếu trạm lân cận để tách lỗi cảm biến khỏi ô nhiễm thật |
| C07 | Ramirez-Espinosa et al. (2024). Improving Data Quality of Low-Cost Light-Scattering PM Sensors: Toward Automatic Air Quality Monitoring in Urban Environments. IEEE Internet of Things Journal 11(17). | Chuỗi xử lý phát hiện lỗi, lọc, loại ngoại lai cho cảm biến PM |
| C08 | Wu et al. (2023). Detecting Inaccurate Sensors on a Large-Scale Sensor Network Using Centralized and Localized Graph Neural Networks. IEEE Sensors J. (bản tác giả). | Phát hiện cảm biến PM2.5 sai dựa trên quan hệ không gian |
| C09 | Lin et al. (2022). Learning to Identify Malfunctioning Sensors in a Large-Scale Sensor Network. IEEE Sensors J. (bản tác giả). | Phát hiện cảm biến PM2.5 hỏng bằng dự báo rồi so lệch |

## D. Dự báo PM2.5 (LightGBM, đa mốc thời gian, baseline persistence)
| File | Tài liệu | Dùng cho phần |
|---|---|---|
| D01 | Ke et al. (2017). LightGBM: A Highly Efficient Gradient Boosting Decision Tree. NeurIPS. | Mô hình dự báo |
| D02 | Wang & Du (2026). Same-Hour Estimation and Multi-Horizon Forecasting of PM2.5 in Beijing (arXiv:2607.07279, preprint). | Dự báo +1h, +6h, +24h so với persistence |
| D03 | Berlinghieri et al. (2024). Are Hourly PM2.5 Forecasts Sufficiently Accurate to Plan Your Day? (arXiv:2409.05866). | Định nghĩa baseline persistence, đánh giá dự báo theo giờ |
| D04 | Zhong et al. (2021). Robust prediction of hourly PM2.5 from meteorological data using LightGBM. National Science Review 8:nwaa307. | LightGBM cho PM2.5 theo giờ |
| D05 | Yang et al. (2022). Identifying a suitable model for predicting hourly pollutant concentrations by using low-cost microstation data and machine learning. Scientific Reports 12:19949. | So LightGBM với LSTM trên dữ liệu cảm biến giá rẻ |

## E. Nghiên cứu PM2.5 tại Việt Nam
| File | Tài liệu | Ghi chú |
|---|---|---|
| E01 | Nguyen, Dao, Nguyen (2024). Development of Machine Learning and Deep Learning Prediction Models for PM2.5 in Ho Chi Minh City, Vietnam. Atmosphere 15, 1163. | TP.HCM |
| E02 | Nguyen, Trinh, Vu, Bao (2024). Statistical and machine learning approaches for estimating pollution of fine particulate matter (PM2.5) in Vietnam. JEELM 32(4). | Việt Nam, so ARIMA/RF/LSTM |
| E03 | Hai et al. (2023). Machine Learning Models for Fine Particulate Matter (PM2.5) Prediction: A Case Study in Bac Ninh Province, Vietnam. Int. J. Geoinformatics 19(12). | Bắc Ninh, cạnh Hà Nội |
| E04 | Nguyễn Thiên Tân, Bùi Văn Hậu, Đỗ Quang Hiệp (2025). Ứng dụng CNN-LSTM để phân tích nồng độ PM2.5 sử dụng trạm quan trắc tại khu công nghiệp Hòa Xá - Nam Định. Tạp chí KH&CN ĐH Công nghiệp Hà Nội 61(7). | Tiếng Việt |
| E05 | Nguyễn Phúc Hiếu, Đỗ Dương Hoàng Vân, Đào Nguyên Khôi (2024). Xây dựng mô hình mô phỏng chỉ số chất lượng không khí cho TP. Hồ Chí Minh bằng phương pháp học máy. Tạp chí Khí tượng Thủy văn 761, 13-24. | Tiếng Việt, TP.HCM |
| E06 | Cao & Pham (2024). Predicting air pollution from monitoring data using artificial intelligence models. Transport and Communications Science Journal 75(3). | Tác giả ở Hà Nội |
| E07 | Le et al. (2022). A PM2.5 concentration prediction framework with vehicle tracking system: From cause to effect (arXiv:2212.01761). | Việt Nam, PM2.5 và mật độ giao thông |
| E08 | Ly et al. (2018). Characterizing PM2.5 in Hanoi with new high temporal resolution sensor. Aerosol and Air Quality Research (bản accepted manuscript). | Hà Nội, PM2.5 theo giờ |
