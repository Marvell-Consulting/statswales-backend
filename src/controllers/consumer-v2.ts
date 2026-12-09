import { NextFunction, Request, Response } from 'express';
import { EntityNotFoundError } from 'typeorm';
import { format as pgformat } from '@scaleleap/pg-format';

import { logger } from '../utils/logger';
import { Locale } from '../enums/locale';
import { UnknownException } from '../exceptions/unknown.exception';
import { PublishedDatasetRepository, withPublishedRevision } from '../repositories/published-dataset';
import { PublishedRevisionRepository } from '../repositories/published-revision';
import { NotFoundException } from '../exceptions/not-found.exception';
import { BadRequestException } from '../exceptions/bad-request.exception';
import { isDownloadFormat, OutputFormats } from '../enums/output-formats';
import { TopicDTO } from '../dtos/topic-dto';
import { PublishedTopicsDTO } from '../dtos/published-topics-dto';
import { PublishedTopicRepository } from '../repositories/published-topic';
import { DEFAULT_PAGE_SIZE, MAX_PAGE_SIZE } from '../utils/page-defaults';
import { clamp } from '../utils/clamp';
import { ConsumerRevisionDTO } from '../dtos/consumer-revision-dto';
import {
  BuildDataQueryResult,
  buildDataQuery,
  sendCsv,
  sendExcel,
  sendFilters,
  sendFrontendView,
  sendHtml,
  sendJson
} from '../services/consumer-view-v2';
import { Dataset } from '../entities/dataset/dataset';
import { DataOptionsDTO, DEFAULT_DATA_OPTIONS, FRONTEND_DATA_OPTIONS, PivotOptionsDTO } from '../dtos/data-options-dto';
import { PageOptions } from '../interfaces/page-options';
import { dtoValidator } from '../validators/dto-validator';
import { QueryStoreRepository } from '../repositories/query-store';
import { QueryStore } from '../entities/query-store';
import {
  format2Validator,
  pageNumberValidator,
  pageSizeValidator,
  searchKeywordsValidator,
  searchModeValidator
} from '../validators';
import {
  dateColumnsFromDimensions,
  getFilterTable,
  getFilterTableQuery,
  resolveDimensionToFactTableColumn,
  resolveFactColumnToDimension
} from '../utils/consumer';
import { parseSortByParam, parseSortByToObjects } from '../utils/parse-sort-by-param';
import { ConsumerDatasetDTO } from '../dtos/consumer-dataset-dto';
import { PublisherDTO } from '../dtos/publisher-dto';
import { createPivotOutputUsingDuckDB, createPivotQuery, getPivotRowCount, langToLocale } from '../services/pivots';
import { FieldValidationError, matchedData } from 'express-validator';
import { parsePageOptions } from '../utils/parse-page-options';
import { SearchMode } from '../enums/search-mode';
import { DatasetListItemDTO } from '../dtos/dataset-list-item-dto';
import { ResultsetWithCount } from '../interfaces/resultset-with-count';
import { SearchLogRepository } from '../repositories/search-log';
import { SmartSearchService } from '../services/smart-search';
import { QueryStoreDto } from '../dtos/query-store-dto';
import { dbManager } from '../db/database-manager';
import { METADATA_TABLE_NAME } from '../services/cube-builder';
import { CubeMetaDataKeys } from '../enums/cube-metadata-keys';

export const listPublishedDatasets = async (req: Request, res: Response, next: NextFunction): Promise<void> => {
  logger.info('Listing published datasets...');

  try {
    const lang = req.language as Locale;
    const pageNumber = Math.max(1, parseInt(req.query.page_number as string, 10) || 1);
    const pageSize = clamp(parseInt(req.query.page_size as string, 10) || DEFAULT_PAGE_SIZE, 1, MAX_PAGE_SIZE);

    const results = await PublishedDatasetRepository.listPublishedByLanguage(lang, pageNumber, pageSize);

    res.json(results);
  } catch (err) {
    logger.error(err, 'Failed to fetch published dataset list');
    next(new UnknownException());
  }
};

export const getPublishedDatasetById = async (req: Request, res: Response): Promise<void> => {
  const lang = req.language as Locale;
  const dataset = await PublishedDatasetRepository.getById(res.locals.datasetId, withPublishedRevision);
  const datasetDTO = ConsumerDatasetDTO.fromDataset(dataset, lang);

  if (dataset.userGroupId) {
    const userGroup = await PublishedDatasetRepository.getPublisherOrganisation(dataset.id);
    if (userGroup) {
      datasetDTO.publisher = PublisherDTO.fromUserGroup(userGroup, lang);
    }
  }

  res.json(datasetDTO);
};

// Loads a stored filter for a public endpoint. Only serves it for the dataset it was made for, and only while its
// revision is published, because filters are also created for revisions that are not published. Throws
// EntityNotFoundError otherwise, which callers turn into a 404.
async function getPublishedFilter(datasetId: string, filterId: string): Promise<QueryStore> {
  const queryStore = await QueryStoreRepository.getById(filterId);
  if (queryStore.datasetId !== datasetId) {
    throw new EntityNotFoundError(QueryStore, { id: filterId });
  }
  await PublishedRevisionRepository.getById(queryStore.revisionId);
  return queryStore;
}

async function parsePivotPageOptions(req: Request, validateXY = true): Promise<PageOptions> {
  logger.debug('Parsing page options from request...');
  const validations = [format2Validator(), pageNumberValidator(), pageSizeValidator()];

  for (const validation of validations) {
    const result = await validation.run(req);
    if (!result.isEmpty()) {
      const error = result.array()[0] as FieldValidationError;
      throw new BadRequestException(`${error.msg} for ${error.path}`);
    }
  }

  const params = matchedData(req);
  const sort = parseSortByParam(req.query.sort_by as string);
  let xAxis: string | string[] | undefined = undefined;
  let yAxis: string | string[] | undefined = undefined;
  if (validateXY) {
    xAxis = req.query.x as string;
    yAxis = req.query.y as string;
    if (!xAxis || !yAxis) throw new BadRequestException('errors.invalid_pivot_params');
    xAxis = xAxis.split(',').map((x) => x.trim());
    yAxis = yAxis.split(',').map((y) => y.trim());
    if (xAxis.length === 1) xAxis = xAxis[0];
    if (yAxis.length === 1) yAxis = yAxis[0];
  }

  const formatParam = params.format as OutputFormats | undefined;
  if (!formatParam) {
    throw new BadRequestException('errors.output_format_required');
  }

  const format = formatParam;
  const pageSize = params.page_size ?? (isDownloadFormat(format) ? undefined : DEFAULT_PAGE_SIZE);

  if (!isDownloadFormat(format) && pageSize !== undefined && pageSize > MAX_PAGE_SIZE) {
    throw new BadRequestException(`page_size must not exceed ${MAX_PAGE_SIZE}`);
  }

  return {
    x: xAxis,
    y: yAxis,
    format,
    pageNumber: params.page_number ?? 1,
    pageSize,
    sort,
    locale: req.language as Locale
  };
}

export const getPublishedDatasetData = async (req: Request, res: Response, next: NextFunction): Promise<void> => {
  logger.debug(`Getting dataset data for ${res.locals.datasetId}...`);
  const filterId = req.params.filter_id as string | undefined;
  const dataset = res.locals.dataset as Dataset;

  const publishedRevision = await PublishedRevisionRepository.getLatestByDatasetId(dataset.id);
  if (!publishedRevision) return next(new NotFoundException('errors.no_published_revision'));

  try {
    const pageOptions = await parsePageOptions(req, { requireFormat: true });
    const dataOptions = pageOptions.format === OutputFormats.Frontend ? FRONTEND_DATA_OPTIONS : DEFAULT_DATA_OPTIONS;

    const queryStore = filterId
      ? await getPublishedFilter(dataset.id, filterId)
      : await QueryStoreRepository.getByRequest(dataset.id, publishedRevision.id, dataOptions);

    // ensurePublishedDataset loads a lean dataset (no factTable). buildDataQuery
    // needs the fact-table columns to resolve a deterministic sort plan for
    // both cursor-mode and offset-mode pagination, and the dimensions to sort
    // date columns newest first, so reload with both when either is missing.
    const datasetForBuild =
      dataset.factTable && dataset.dimensions
        ? dataset
        : await PublishedDatasetRepository.getById(dataset.id, { factTable: true, dimensions: true });

    const buildResult = await buildDataQuery(queryStore, pageOptions, datasetForBuild);
    await sendFormattedResponse(buildResult, queryStore, pageOptions, res);
  } catch (err) {
    if (res.headersSent) {
      logger.error(err, 'Error detected fetching data after headers already sent');
      return;
    }
    if (err instanceof EntityNotFoundError) {
      return next(new NotFoundException('errors.filter_id_not_found'));
    }
    if (err instanceof NotFoundException || err instanceof BadRequestException) {
      return next(err);
    }
    logger.error(err, 'Error getting published dataset data');
    next(new UnknownException());
  }
};

// Hidden end point allows pivots on existing non-pivot queries and allows for multi-dimensional pivots
export const getPublishedDatasetPivot = async (req: Request, res: Response, next: NextFunction): Promise<void> => {
  logger.debug(`Getting dataset data for ${res.locals.datasetId}...`);
  const filterId = req.params.filter_id as string | undefined;
  const dataset = res.locals.dataset as Dataset;
  const publishedRevision = await PublishedRevisionRepository.getLatestByDatasetId(dataset.id);
  if (!publishedRevision) return next(new NotFoundException('errors.no_published_revision'));

  try {
    const pageOptions = await parsePivotPageOptions(req);
    const dataOptions = pageOptions.format === OutputFormats.Frontend ? FRONTEND_DATA_OPTIONS : DEFAULT_DATA_OPTIONS;

    const queryStore = filterId
      ? await getPublishedFilter(dataset.id, filterId)
      : await QueryStoreRepository.getByRequest(dataset.id, publishedRevision.id, dataOptions);

    const lang = langToLocale(pageOptions.locale);

    const pivotQuery = await createPivotQuery(lang, queryStore, pageOptions);
    await createPivotOutputUsingDuckDB(res, lang, pivotQuery, pageOptions, queryStore);
  } catch (err) {
    if (err instanceof EntityNotFoundError) {
      return next(new NotFoundException('errors.filter_id_not_found'));
    }
    if (err instanceof NotFoundException || err instanceof BadRequestException) {
      return next(err);
    }
    logger.error(err, 'Error getting published dataset data');
    next(new UnknownException());
  }
};

export const getFilterIdDetails = async (req: Request, res: Response, next: NextFunction): Promise<void> => {
  const filterId = req.params.filter_id as string | undefined;
  const dataset = res.locals.dataset as Dataset;
  const publishedRevision = await PublishedRevisionRepository.getLatestByDatasetId(dataset.id);
  if (!publishedRevision) return next(new NotFoundException('errors.no_published_revision'));
  const pageOptions = await parsePageOptions(req);

  try {
    const dataOptions = pageOptions.format === OutputFormats.Frontend ? FRONTEND_DATA_OPTIONS : DEFAULT_DATA_OPTIONS;
    const queryStore = filterId
      ? await getPublishedFilter(dataset.id, filterId)
      : await QueryStoreRepository.getByRequest(dataset.id, publishedRevision.id, dataOptions);

    res.status(200).send(QueryStoreDto.fromQueryStore(queryStore));
  } catch (err) {
    if (err instanceof EntityNotFoundError) {
      return next(new NotFoundException('errors.filter_id_not_found'));
    }
    if (err instanceof NotFoundException || err instanceof BadRequestException) {
      return next(err);
    }
    logger.error(err, 'Error getting filter ID details');
    next(new UnknownException());
  }
};

export const getPublishedDatasetPivotFromId = async (
  req: Request,
  res: Response,
  next: NextFunction
): Promise<void> => {
  logger.debug(`Getting dataset data for ${res.locals.datasetId}...`);
  const filterId = req.params.filter_id as string | undefined;
  const dataset = res.locals.dataset as Dataset;
  const publishedRevision = await PublishedRevisionRepository.getLatestByDatasetId(dataset.id);
  if (!publishedRevision) return next(new NotFoundException('errors.no_published_revision'));

  try {
    const pageOptions = await parsePivotPageOptions(req, false);
    const dataOptions = pageOptions.format === OutputFormats.Frontend ? FRONTEND_DATA_OPTIONS : DEFAULT_DATA_OPTIONS;

    const queryStore = filterId
      ? await getPublishedFilter(dataset.id, filterId)
      : await QueryStoreRepository.getByRequest(dataset.id, publishedRevision.id, dataOptions);

    if (!queryStore.requestObject.pivot) {
      throw new BadRequestException('errors.not_a_pivot_filter');
    }

    pageOptions.x = queryStore.requestObject.pivot.x;
    pageOptions.y = queryStore.requestObject.pivot.y;

    const lang = langToLocale(pageOptions.locale);

    logger.debug('Generating query for pivot');
    const pivotQuery = await createPivotQuery(lang, queryStore, pageOptions);
    logger.debug(`Generating pivot query output using query ${pivotQuery}`);
    await createPivotOutputUsingDuckDB(res, lang, pivotQuery, pageOptions, queryStore);
  } catch (err) {
    if (err instanceof EntityNotFoundError) {
      return next(new NotFoundException('errors.filter_id_not_found'));
    }
    if (err instanceof NotFoundException || err instanceof BadRequestException) {
      return next(err);
    }
    logger.error(err, 'Error getting published dataset data');
    next(new UnknownException());
  }
};

export const generatePivotFilterId = async (req: Request, res: Response, next: NextFunction): Promise<void> => {
  logger.debug(`Generating filter ID for published dataset ${res.locals.datasetId}...`);
  const dataset = res.locals.dataset as Dataset;
  const publishedRevision = await PublishedRevisionRepository.getLatestByDatasetId(dataset.id);
  if (!publishedRevision) return next(new NotFoundException('errors.no_published_revision'));

  try {
    const dataOptions = await dtoValidator(PivotOptionsDTO, req.body);

    if (!dataOptions.pivot?.x || !dataOptions.pivot?.y) {
      throw new BadRequestException('errors.invalid_pivot_params');
    }

    if (dataOptions.pivot.x.split(',').length > 1 || dataOptions.pivot.y.split(',').length > 1) {
      throw new BadRequestException('errors.pivot_only_one_column');
    }

    if (!dataOptions.options) {
      dataOptions.options = DEFAULT_DATA_OPTIONS.options;
    }

    const lang = langToLocale(req.language);
    const filterTable = await getFilterTable(publishedRevision.id);

    let xCol = dataOptions.pivot.x;
    let yCol = dataOptions.pivot.y;
    if (dataOptions.options?.use_raw_column_names) {
      try {
        xCol = resolveFactColumnToDimension(xCol, lang, filterTable);
      } catch (_) {
        throw new BadRequestException('errors.invalid_pivot_x_column');
      }
      try {
        yCol = resolveFactColumnToDimension(yCol, lang, filterTable);
      } catch (_) {
        throw new BadRequestException('errors.invalid_pivot_y_column');
      }
    } else {
      try {
        xCol = resolveDimensionToFactTableColumn(xCol, filterTable);
      } catch (_) {
        throw new BadRequestException('errors.invalid_pivot_x_column');
      }
      try {
        yCol = resolveDimensionToFactTableColumn(yCol, filterTable);
      } catch (_) {
        throw new BadRequestException('errors.invalid_pivot_y_column');
      }
    }

    if (dataOptions?.filters && dataOptions?.filters.length > 0) {
      for (const filter of dataOptions.filters) {
        let colName = Object.keys(filter)[0];
        const filterValues = Object.values(filter)[0] as string[];
        if (dataOptions.options?.use_raw_column_names) {
          colName = resolveFactColumnToDimension(colName, lang, filterTable);
        } else {
          colName = resolveDimensionToFactTableColumn(colName, filterTable);
        }

        if (colName === xCol || colName === yCol) {
          continue;
        }

        if (filterValues.length > 1) {
          throw new BadRequestException('errors.pivot_non_axis_multi_value');
        }
      }
    }

    const queryStore = await QueryStoreRepository.getByRequest(dataset.id, publishedRevision.id, dataOptions);

    // Backfill totalPivotLines for this query if it has not been computed yet.
    if (queryStore.totalPivotLines == null) {
      // queryStore.query is keyed by full locale ('en-GB' / 'cy-GB'), so normalise
      // before passing — req.language may come in as a short code like 'en'.
      const locale = langToLocale(req.language);
      const query = await createPivotQuery(locale, queryStore, {
        format: OutputFormats.Json,
        locale,
        pageNumber: 0,
        sort: [],
        x: dataOptions.pivot.x,
        y: dataOptions.pivot.y
      });
      const totalPivotLines = await getPivotRowCount(query);
      // Ensure we always persist a finite numeric value.
      queryStore.totalPivotLines = Number.isFinite(totalPivotLines) ? totalPivotLines : 0;
      await queryStore.save();
    }
    res.json({ filterId: queryStore.id });
  } catch (err) {
    if (err instanceof NotFoundException || err instanceof BadRequestException) {
      return next(err);
    }
    logger.error(err, 'Error generating filter ID');
    return next(new UnknownException());
  }
};

export const generateFilterId = async (req: Request, res: Response, next: NextFunction): Promise<void> => {
  logger.info(`Generating filter ID for published dataset ${res.locals.datasetId}...`);
  const dataset = res.locals.dataset as Dataset;
  const publishedRevision = await PublishedRevisionRepository.getLatestByDatasetId(dataset.id);
  if (!publishedRevision) return next(new NotFoundException('errors.no_published_revision'));

  try {
    const dataOptions = await dtoValidator(DataOptionsDTO, req.body);
    const queryStore = await QueryStoreRepository.getByRequest(dataset.id, publishedRevision.id, dataOptions);
    res.json({ filterId: queryStore.id });
  } catch (err) {
    if (err instanceof NotFoundException || err instanceof BadRequestException) {
      return next(err);
    }
    logger.error(
      { err, datasetId: dataset.id, revisionId: publishedRevision.id, body: req.body },
      'Error generating filter ID'
    );
    return next(new UnknownException());
  }
};

export const getPublishedDatasetFilters = async (req: Request, res: Response, next: NextFunction): Promise<void> => {
  logger.debug('Getting published dataset filters...');
  const dataset = res.locals.dataset as Dataset;
  const publishedRevision = await PublishedRevisionRepository.getLatestByDatasetId(dataset.id);
  if (!publishedRevision) return next(new NotFoundException('errors.no_published_revision'));

  let filterTableVersion = 1;
  const cubeDataSource = dbManager.getCubeDataSource().createQueryRunner();
  try {
    const filterTableVersionRes: { value: string }[] = await cubeDataSource.query(
      pgformat(
        'SELECT value FROM %I.%I WHERE key = %L',
        publishedRevision.id,
        METADATA_TABLE_NAME,
        CubeMetaDataKeys.FilterTableVersion
      )
    );
    if (filterTableVersionRes.length > 0) {
      const parsedFilterTableVersion = parseInt(filterTableVersionRes[0].value, 10);
      if (!Number.isNaN(parsedFilterTableVersion)) filterTableVersion = parsedFilterTableVersion;
    }
  } catch (err) {
    logger.warn(err, 'Something went wrong trying to query for filter table version.');
  } finally {
    await cubeDataSource.release();
  }

  try {
    const locale = req.language as Locale;
    const query = getFilterTableQuery(publishedRevision.id, filterTableVersion, locale);
    const datasetWithDimensions = await PublishedDatasetRepository.getById(dataset.id, { dimensions: true });
    await sendFilters(query, res, dateColumnsFromDimensions(datasetWithDimensions.dimensions ?? []));
  } catch (err) {
    if (err instanceof NotFoundException || err instanceof BadRequestException) {
      return next(err);
    }
    logger.error(err, 'Error getting published dataset filters');
    return next(new UnknownException('errors.unknown_error'));
  }
};

export const listRootTopics = async (req: Request, res: Response, next: NextFunction): Promise<void> => {
  logger.info('fetching root level topics with at least one published dataset');

  try {
    const lang = req.language as Locale;
    const subTopics = await PublishedDatasetRepository.listPublishedTopics(lang);

    const data: PublishedTopicsDTO = {
      selectedTopic: undefined,
      children: subTopics ? subTopics.map((topic) => TopicDTO.fromTopic(topic, lang)) : undefined,
      parents: undefined,
      datasets: undefined
    };

    res.json(data);
  } catch (error) {
    logger.error(error, 'Error listing published topics');
    next(new UnknownException());
  }
};

export const listSubTopics = async (req: Request, res: Response, next: NextFunction): Promise<void> => {
  logger.info('fetching sub-topics with at least one published dataset');
  const topicId = req.params.topic_id;
  const lang = req.language as Locale;

  if (topicId && !/^\d+$/.test(topicId)) {
    next(new NotFoundException('errors.invalid_topic_id'));
    return;
  }

  const allowedColumns = ['first_published_at', 'last_updated_at', 'title'];
  const sortBy = parseSortByToObjects(req.query.sort_by as string) ?? [];

  sortBy.forEach((sort) => {
    if (!allowedColumns.includes(sort.columnName)) {
      throw new BadRequestException('errors.invalid_sort_by');
    }
  });

  const topic = topicId ? await PublishedTopicRepository.findOneBy({ id: parseInt(topicId, 10) }) : undefined;

  if (topicId && !topic) {
    next(new NotFoundException('errors.topic_not_found'));
    return;
  }

  try {
    const subTopics = await PublishedDatasetRepository.listPublishedTopics(lang, topicId);
    const parents = topic ? await PublishedTopicRepository.getParents(topic.path) : undefined;
    const isLeafTopic = topic && subTopics.length === 0;
    let datasets;

    if (isLeafTopic) {
      // if this is a leaf topic (no children) then also fetch datasets
      const pageNumber = Math.max(1, parseInt(req.query.page_number as string, 10) || 1);
      const pageSize = clamp(parseInt(req.query.page_size as string, 10) || 1000, 1, MAX_PAGE_SIZE);
      datasets = await PublishedDatasetRepository.listPublishedByTopic(topicId, lang, pageNumber, pageSize, sortBy);
    }

    const data: PublishedTopicsDTO = {
      selectedTopic: topic ? TopicDTO.fromTopic(topic, lang) : undefined,
      children: subTopics ? subTopics.map((topic) => TopicDTO.fromTopic(topic, lang)) : undefined,
      parents: parents ? parents.map((parent) => TopicDTO.fromTopic(parent, lang)) : undefined,
      datasets
    };

    res.json(data);
  } catch (error) {
    logger.error(error, 'Error listing published topics');
    next(new UnknownException());
  }
};

export const getPublicationHistory = async (_req: Request, res: Response): Promise<void> => {
  const revisions = await PublishedDatasetRepository.getHistoryById(res.locals.datasetId);
  const revisionDTOs = revisions.map((rev) => ConsumerRevisionDTO.fromRevision(rev));

  res.json(revisionDTOs);
};

export const sendFormattedResponse = async (
  buildResult: BuildDataQueryResult,
  queryStore: QueryStore,
  pageOptions: PageOptions,
  res: Response
): Promise<void> => {
  const sql = buildResult.sql;
  switch (pageOptions.format) {
    case OutputFormats.Frontend:
      // consumer view: load via PublishedDatasetRepository (consumer pool, published-only)
      return sendFrontendView(
        buildResult,
        queryStore,
        pageOptions,
        res,
        PublishedDatasetRepository.getById.bind(PublishedDatasetRepository)
      );
    case OutputFormats.Csv:
      return sendCsv(sql, queryStore, res);
    case OutputFormats.Excel:
      return sendExcel(sql, queryStore, res);
    case OutputFormats.Json:
      return sendJson(sql, queryStore, res);
    case OutputFormats.Html:
      return sendHtml(sql, queryStore, res);
    default:
      res.status(400).json({ error: 'Format not supported' });
  }
};

export const searchPublishedDatasets = async (req: Request, res: Response, next: NextFunction): Promise<void> => {
  try {
    for (const validation of [searchKeywordsValidator(), searchModeValidator()]) {
      const errors = await validation.run(req);
      if (!errors.isEmpty()) {
        const error = errors.array()[0] as FieldValidationError;
        throw new BadRequestException(`${error.msg} for ${error.path}`);
      }
    }

    const { mode = SearchMode.Basic, keywords } = matchedData(req);
    const { pageNumber, pageSize, locale } = await parsePageOptions(req);
    logger.info(`Searching published datasets with mode: ${mode} keywords: ${keywords} lang: ${locale}`);

    let results: ResultsetWithCount<DatasetListItemDTO>;

    switch (mode) {
      case SearchMode.Basic:
        results = await PublishedDatasetRepository.searchBasic(locale, keywords, pageNumber, pageSize);
        break;

      case SearchMode.BasicSplit:
        results = await PublishedDatasetRepository.searchBasicSplit(locale, keywords, pageNumber, pageSize);
        break;

      case SearchMode.FTS:
        results = await PublishedDatasetRepository.searchFTS(locale, keywords, false, pageNumber, pageSize);
        break;

      case SearchMode.FTSSimple:
        results = await PublishedDatasetRepository.searchFTS(locale, keywords, true, pageNumber, pageSize);
        break;

      case SearchMode.Fuzzy:
        results = await PublishedDatasetRepository.searchFuzzy(locale, keywords, pageNumber, pageSize);
        break;

      case SearchMode.Smart:
        results = await SmartSearchService.search(locale, keywords, pageNumber, pageSize);
        break;

      default:
        throw new BadRequestException('errors.invalid_search_mode');
    }

    await SearchLogRepository.save(SearchLogRepository.create({ mode, keywords, resultCount: results.count }));

    res.json(results);
  } catch (err) {
    logger.error(err, 'Failed to search published datasets');
    if (err instanceof NotFoundException || err instanceof BadRequestException) {
      return next(err);
    }
    next(new UnknownException());
  }
};
