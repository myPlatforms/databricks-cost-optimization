# Databricks 비용 최적화

Databricks 비용 최적화 가이드(HTML 슬라이드)와 참고 툴을 모아 둔 페이지입니다. GitHub Pages로 서빙됩니다.

**주소**: https://myplatforms.github.io/databricks-cost-optimization/

> 기준일 2026-12-14 · 공식 문서 기반으로 작성된 한국어 버전입니다. 기능 상태(GA · Public Preview · Beta)와 수치는 기준일의 공식 문서 표기를 따르며, 정확한 내용은 각 장에 연결한 원문을 확인하세요.

## 내용

**비용 최적화 가이드** (`index.html`, 본문 38장 + 마무리 1장): AWS · Azure 공통 내용 중심이며, 클라우드별로 다른 부분은 나누어 표기합니다. 단가는 클라우드 · 리전 · Edition · 계약에 따라 다르므로 금액 대신 [공식 가격 페이지](https://www.databricks.com/product/pricing)를 안내합니다.

| Part | 주제 | 주요 내용 |
|---|---|---|
| 1 | 비용의 이해 | 비용 최적화 4원칙, 비용 구성(DBU + 클라우드 인프라), DBU 결정 요소, 서버리스와 클래식 비교, 워크로드별 컴퓨트 선택 |
| 2 | 비용 가시성과 관리 | 비용 관련 시스템 테이블, 비용 계산 쿼리, 태그와 서버리스 사용량 정책, 예산과 알림, Governance Hub와 사용량 대시보드 |
| 3 | 컴퓨트 최적화 | Job compute, Photon, 서버리스 성능 모드, 인스턴스 풀과 잡 큐잉, 오토스케일링 · 자동 종료, 스팟 · 인스턴스 유형, 클러스터 사이징, SQL 웨어하우스, 지출 보호 장치 |
| 4 | 성능 최적화와 비용 | 총비용 = 시간당 비용 × 실행 시간, 관리형 테이블 · 예측 최적화 · Liquid Clustering, Delta 유지 관리, 코드 최적화 |
| 5 | 거버넌스와 실행 | 컴퓨트 정책, 비용 최적화 체크리스트, 비용 관리 성숙도 4단계 |

각 Part 끝의 "참고 문서" 장에 근거 문서(AWS 문서 + 같은 내용의 Azure 문서)를 모았습니다. 출발점이 되는 원문은 다음과 같습니다.

- [Cost optimization for Databricks](https://docs.databricks.com/aws/en/lakehouse-architecture/cost-optimization/) ([Azure](https://learn.microsoft.com/en-us/azure/databricks/lakehouse-architecture/cost-optimization/))
- [Best practices for cost optimization](https://docs.databricks.com/aws/en/lakehouse-architecture/cost-optimization/best-practices) ([Azure](https://learn.microsoft.com/en-us/azure/databricks/lakehouse-architecture/cost-optimization/best-practices))
- [Cost management tools on Databricks](https://docs.databricks.com/aws/en/admin/usage/) ([Azure](https://learn.microsoft.com/en-us/azure/databricks/admin/usage/))

## 참고 툴

가이드의 마지막 본문 장(목차의 "참고 툴 · SQL Warehouse 가격 시뮬레이터")에서도 열 수 있습니다.

| 툴 | 설명 | 형식 | 대상 |
|---|---|---|---|
| [SQL Warehouse 가격 시뮬레이터](tools/sql-warehouse-price-simulator/) | Classic / Pro / Serverless 비용을 Databricks(DBU)와 클라우드 인프라(VM + 디스크)로 나눠 비교. 통합 버전 + AWS 전용 버전(`_AWS`) | Databricks 노트북 | AWS 서울 · Azure Korea Central |

새 툴은 `tools/<툴 이름>/` 폴더에 README와 함께 추가하고, 이 표와 가이드의 "참고 툴" 장에 등록합니다.

## 로컬 미리보기

```bash
open index.html
```

단일 정적 HTML(self-contained)이라 빌드 스텝이 없습니다. 슬라이드는 1280×720 고정 크기이며 화면 크기에 맞춰 축소 · 확대되고, 인쇄(PDF 저장) 시 한 장씩 같은 크기로 출력됩니다. 키보드 ← → 로 이동하고, T로 목차를 열며, 주소 끝에 `#번호`를 붙이면 해당 장이 바로 열립니다. `main` 브랜치 루트에서 GitHub Pages가 직접 서빙합니다.
